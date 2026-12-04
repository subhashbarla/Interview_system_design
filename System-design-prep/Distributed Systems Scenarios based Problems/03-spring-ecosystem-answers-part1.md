# 03 — Answers, Part 1: Spring Ecosystem (S01–S10)

Staff-level reference answers for `03-spring-ecosystem-questions.md`. Question IDs and follow-up numbers match the question sheet.

**Conventions used below.** Property names are Spring Boot 3.x names unless a version is stated. "Boot" means Spring Boot; "the context" means the Spring `ApplicationContext`; "persistence context" means the Hibernate `Session` / JPA `EntityManager` first-level cache. Where the scenario does not give a number (for example a probe period), the assumption is stated next to the arithmetic. Anything marked "verify for your version" is behaviour that has changed between releases and should be checked against the reference documentation for the exact version you run.

---

## S01 — Ninety-five seconds to start, and Kubernetes keeps killing it

### The 60-second answer

Two separate problems. The probe design is wrong: a liveness probe with a fixed 60 s initial delay is being used to cover a 95 s startup, so the kubelet kills a healthy process that is still booting and the pod loops forever. That is fixed today with a `startupProbe` whose budget (`failureThreshold × periodSeconds`) comfortably exceeds worst-case startup; liveness and readiness do not run until it succeeds. The second problem is that 95 s is far too slow for a service that must scale out during a spike. Startup of a Boot application is almost entirely CPU-bound, single-threaded work (class loading, classpath scanning, Hibernate metamodel construction for 220 entities, building 35 Feign child contexts, creating 1,400 beans) executed by a cold, interpreting Java Virtual Machine (JVM), and a 1-CPU limit makes the main thread share one core's quota with the Just-In-Time (JIT) compiler and the garbage collector. I would measure by phase and by bean with `BufferingApplicationStartup` or Java Flight Recorder (JFR), attack the largest phases, give the container more CPU during startup, add a Class Data Sharing (CDS) archive, and put a startup-time budget in Continuous Integration (CI) so it cannot creep back.

### Mechanism from first principles

**Why the pod loops.** Assume the liveness probe is `initialDelaySeconds: 60`, `periodSeconds: 10`, `failureThreshold: 3` (the defaults for the last two). Tomcat only binds its port near the end of context refresh, so every probe before that gets "connection refused".

```
t=0s      container starts, JVM boots, context refresh begins
t=60s     first liveness probe  -> connection refused (fail 1)
t=70s     second probe          -> fail 2
t=80s     third probe           -> fail 3 -> kubelet kills the container
t=95s     (never reached) Tomcat would have started here
t=80s+    restart; restart backoff 10s, 20s, 40s ... capped at 5 min (CrashLoopBackOff)
```

The application needs 95 s and is given 80 s. Because every restart begins again from zero, it never succeeds. Under the spike it was worse: 40 new pods started at once, often several on the same node, so they also competed for node CPU, and startup stretched beyond 95 s.

**Where 95 s goes.** Boot startup is a pipeline run mostly on the `main` thread:

| Phase | What is happening | Why it is slow here |
|---|---|---|
| JVM boot and class loading | 15,000–25,000 classes read from the nested jar, verified, linked | Bytecode verification and nested-jar lookup are CPU work; nothing is compiled yet |
| Environment and bean definition loading | Component scan, `@Configuration` parsing, about 150 auto-configuration classes evaluated against conditions | Scanning reads class files with ASM; cost grows with the size of the scanned packages |
| Hibernate bootstrap | Build mapping metadata for 220 entities, connect to the database to read JDBC metadata, build persisters, loaders and proxies, validate named queries, optionally validate the schema | Usually the single largest phase in a JPA-heavy service; `ddl-auto=validate` adds catalogue queries per table |
| Spring Data repositories | A proxy per repository; every derived query method and `@Query` is parsed and validated | Proportional to repositories × query methods |
| Feign clients | Each `@FeignClient` gets its own child application context (a `NamedContextFactory`) | 35 child contexts each re-run a small refresh |
| Singleton instantiation | 1,400 beans created, post-processed, proxied (CGLIB for `@Transactional`, `@Cacheable`) | Reflection plus proxy class generation |
| Web server start, runners | Tomcat binds, `ApplicationRunner`s execute, readiness becomes `ACCEPTING_TRAFFIC` | Usually small unless a runner does warm-up work |

All of this runs in the interpreter first. The JIT compiler (C1 then C2) compiles hot methods on background threads, and the garbage collector runs concurrently or stops the world. On a normal machine those helpers run on other cores. With a 1-CPU limit they do not, which is follow-up 2.

**What "four minutes with nothing ready" means.** Autoscaling reacts to load with a lag (metrics scrape, Horizontal Pod Autoscaler sync, scheduling, image pull), and the new capacity only counts after startup. If startup alone is 95 s, any spike shorter than about three minutes is over before help arrives. Startup time is therefore a capacity parameter, not a developer-convenience metric.

### Diagnosis

Work in this order: confirm the kill reason, check CPU throttling, then profile startup.

```bash
# 1. Why is the container restarting?
kubectl describe pod orders-7c9f -n shop | sed -n '/Events/,$p'
#   Warning  Unhealthy  Liveness probe failed: dial tcp 10.2.3.4:8080: connect: connection refused
#   Normal   Killing    Container app failed liveness probe, will be restarted
kubectl get pod orders-7c9f -o jsonpath='{.status.containerStatuses[0].restartCount}'

# 2. Is startup CPU-throttled? (cgroup v2)
kubectl exec orders-7c9f -- cat /sys/fs/cgroup/cpu.stat
#   nr_periods 950   nr_throttled 910   throttled_usec 61000000
#   -> throttled in ~96% of the 100 ms periods: the limit is the bottleneck

# 3. What does the JVM think it has?
kubectl exec orders-7c9f -- java -XshowSettings:system -version      # CPU count, memory limit
kubectl exec orders-7c9f -- jcmd 1 VM.flags | tr ' ' '\n' | grep -E 'UseSerialGC|UseG1GC|CICompilerCount'
```

Prometheus equivalents: `container_cpu_cfs_throttled_periods_total / container_cpu_cfs_periods_total` during the first two minutes of a pod's life, and Boot's own `application.started.time` and `application.ready.time` timers (exposed through Micrometer).

**Per-phase and per-bean timing.** Enable the startup recorder:

```java
@SpringBootApplication
public class OrdersApplication {
    public static void main(String[] args) {
        SpringApplication app = new SpringApplication(OrdersApplication.class);
        app.setApplicationStartup(new BufferingApplicationStartup(10_000)); // capacity in steps
        app.run(args);
    }
}
```

```bash
# expose the endpoint on the management port only (see S05), then:
curl -s localhost:9001/actuator/startup | jq -r '
  .timeline.events[]
  | select(.startupStep.name == "spring.beans.instantiate")
  | [.duration, (.startupStep.tags[] | select(.key == "beanName") | .value)] | @tsv' \
  | sort -r | head -20
# PT21.4S   entityManagerFactory
# PT6.9S    jpaMappingContext
# PT0.9S    pricingClient          <- and 34 more like it
```

Durations are inclusive: a bean's time contains the beans it triggered. Read the tree (`parentId`), not just a flat top-20. The JFR alternative is `app.setApplicationStartup(new FlightRecorderApplicationStartup())` plus `-XX:StartFlightRecording:filename=/tmp/startup.jfr,duration=120s`; the same steps appear as JFR events next to class-loading, compilation and GC events, which is what tells you whether the time is "our code" or "the JVM warming up". Hibernate can also log its own bootstrap (`logging.level.org.hibernate=DEBUG` for one run) to split metadata building from schema validation.

### Fix

**Immediate: correct the probes.** Budget: 30 × 5 s = 150 s. Liveness and readiness are suspended until the startup probe succeeds once, so `initialDelaySeconds` disappears.

```yaml
containers:
- name: app
  startupProbe:
    httpGet: { path: /actuator/health/liveness, port: 8080 }
    periodSeconds: 5
    failureThreshold: 30          # 150 s budget; killed only if still not up after that
  livenessProbe:
    httpGet: { path: /actuator/health/liveness, port: 8080 }
    periodSeconds: 10
    failureThreshold: 3
  readinessProbe:
    httpGet: { path: /actuator/health/readiness, port: 8080 }
    periodSeconds: 5
    failureThreshold: 2
  resources:
    requests: { cpu: "1",  memory: 1Gi }
    limits:   { memory: 1Gi }     # no CPU limit, or a limit of 2-4: see follow-up 2
```

**Durable: make startup shorter, largest phase first.**

```properties
# Hibernate: skip JDBC metadata access at boot (Hibernate 6.5+, verify for your version);
# the dialect must then be given explicitly. Validate the schema in CI, not on every pod start.
spring.jpa.properties.hibernate.boot.allow_jdbc_metadata_access=false
spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect
spring.jpa.hibernate.ddl-auto=none

# Spring Data: do not block refresh on repository initialisation
spring.data.jpa.repositories.bootstrap-mode=deferred

# Feign: resolve URL/name attributes lazily (verify the property for your Spring Cloud version)
spring.cloud.openfeign.lazy-attributes-resolution=true

# Remove auto-configuration that the conditions report shows as matched but unused
spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jmx.JmxAutoConfiguration
```

Then the structural items: narrow `@ComponentScan`, `@EntityScan` and `@EnableFeignClients(clients = {...})` to explicit packages or classes instead of scanning the root; mark rarely used Feign clients and heavy beans `@Lazy`; move warm-up work out of `@PostConstruct` into a readiness-gated runner.

**CDS archive** (Boot 3.3 supports this directly; removes most class parsing and verification):

```dockerfile
FROM eclipse-temurin:21-jre AS build
COPY build/libs/orders.jar /tmp/orders.jar
RUN java -Djarmode=tools -jar /tmp/orders.jar extract --destination /app
WORKDIR /app
# training run: start the context, exit at refresh, dump the loaded classes
RUN java -XX:ArchiveClassesAtExit=app.jsa -Dspring.context.exit=onRefresh \
         -Dspring.profiles.active=cds -jar orders.jar

FROM eclipse-temurin:21-jre
COPY --from=build /app /app
WORKDIR /app
ENTRYPOINT ["java", "-XX:SharedArchiveFile=app.jsa", "-jar", "orders.jar"]
```

The training run needs a profile in which the context can refresh without a real database or broker. The archive is only used if the JVM build and the classpath are identical at run time; otherwise the JVM silently ignores it (add `-Xshare:auto -Xlog:cds` to see that).

**Startup budget in CI.** Start the real image with the production CPU request and fail the build when the budget is exceeded:

```bash
docker run -d --name s --cpus=1 --memory=1g -e SPRING_PROFILES_ACTIVE=ci orders:$SHA
timeout 120 sh -c 'until docker logs s 2>&1 | grep -q "Started OrdersApplication"; do sleep 1; done'
secs=$(docker logs s 2>&1 | sed -n 's/.*Started OrdersApplication in \([0-9.]*\) seconds.*/\1/p')
awk -v s="$secs" 'BEGIN { exit (s > 45.0) }' || { echo "startup $secs s exceeds 45 s budget"; exit 1; }
```

**For the autoscaling case** also keep headroom so that a spike is absorbed by running pods while new ones start: scale on a leading signal (requests per pod or queue depth rather than CPU alone), set the target utilisation so that `startup time × growth rate` fits in the headroom, and consider a small pool of low-priority placeholder pods so nodes are already present.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `startupProbe` with generous budget | Stops the kill loop today | Hides slow startup; a truly hung start is detected later (150 s here) | Always; it is the correct probe for this job |
| More CPU at startup (no limit, higher limit, or startup boost) | Often 2–3× faster start with no code change | Burst CPU must exist on the node; noisy-neighbour risk without limits | First lever for JVM services |
| Global lazy initialisation | Large cut in time-to-ready | First requests pay; wiring errors appear at run time, not at deploy | Dev environments; production only with warm-up and tests |
| Deferred repository bootstrap | Repositories and metamodel do not block the main thread | Little gain on 1 CPU; needs a bootstrap executor | Many repositories and more than one core |
| CDS / AOT cache | 20–40% typical (measure) with no behaviour change | Longer image build; archive tied to JDK build and classpath | Default for every service once the build supports it |
| Spring AOT on the JVM | Bean definitions precomputed, less reflection | Conditions and profiles fixed at build time | When you already build per environment-agnostic image and tests cover it |
| Native image | Start in tens of milliseconds, lower memory | Closed-world build, reflection hints, long builds, lower peak throughput without profile-guided optimisation | Scale-to-zero, command-line tools; not a default for a 220-entity JPA service |

### How the fix itself can fail

- **The startup probe budget becomes the new cliff.** Startup grows release by release until it crosses 150 s. Guardrail: the CI budget above and an alert on `application.ready.time` p95.
- **No CPU limit, crowded node.** Forty pods bursting at once on few nodes still starve each other. Guardrail: requests sized honestly, topology spread constraints, and node headroom.
- **Lazy initialisation hides a broken bean.** A missing property surfaces as a 500 on the first request that touches it. Guardrail: a context test with lazy initialisation off, and a warm-up runner that touches critical beans before readiness.
- **Lazy initialisation silently disables side-effect beans.** A bean that nothing injects (a listener, a scheduled job holder) may never be created. Boot excludes some infrastructure through `LazyInitializationExcludeFilter` beans; verify your own with a test or mark them `@Lazy(false)`.
- **`allow_jdbc_metadata_access=false` with the wrong dialect or without schema validation** lets a mapping mismatch reach production. Guardrail: run schema validation as a CI step against a migrated database.
- **A stale CDS archive** is ignored without error and startup regresses. Guardrail: log `-Xlog:cds` at startup and alert on the "archive is not used" message.

### Follow-ups

**1.** Three levels. Whole-process: Boot logs "Started X in N seconds (process running for M)" and publishes `application.started.time` / `application.ready.time`; the gap between N and M is JVM boot before `main`. Per phase and per bean: `ApplicationStartup` steps (`spring.boot.application.starting`, `spring.context.refresh`, `spring.beans.instantiate` tagged with `beanName`, `spring.data.repository.scanning`, and so on), collected with `BufferingApplicationStartup` and read from `/actuator/startup` (GET returns a snapshot, POST drains the buffer), or with `FlightRecorderApplicationStartup` into a JFR file. Below Spring: JFR class-loading, compilation and GC events, and a wall-clock profile (async-profiler in wall mode from process start) to see whether time is in Hibernate, in jar reading or in the interpreter. I would always measure on the production CPU shape, because a laptop with 10 cores gives a different ranking.

**2.** A CPU limit of 1 is a Completely Fair Scheduler (CFS) quota of 100 ms of CPU time per 100 ms period for the whole container, not "one dedicated core". During startup the JVM wants several cores at once: `main` creating beans, C1 and C2 compiling, the garbage collector, and background initialisers such as the pool housekeeper. They all draw from the same 100 ms, so when helpers use 40 ms, `main` gets 60 ms and the container is then frozen until the next period. Secondly, the JVM sizes itself from the limit: with one available processor it is not a "server-class" machine, so it selects the Serial collector, minimal compiler threads and a common pool with parallelism 1. Third, compilation that would have happened in the background is now either delayed (code stays interpreted longer, perhaps 10–50× slower for hot paths) or steals time from `main`. The usual fix is to set a CPU request for steady state and either no limit or a higher limit, or to use a startup boost (in-place pod resize, or an operator that raises CPU until the pod is ready; verify availability for your cluster version). See J20 for the same mechanism applied to GC pauses.

**3.** *Lazy initialisation* (`spring.main.lazy-initialization=true`) creates singletons on first use. It buys the most time because unused and rarely used beans are never built during refresh. It risks first-request latency (the first call may build the `EntityManagerFactory`'s dependants, a client and its pool), late discovery of configuration errors, and beans with side effects never being created. *Deferred repository bootstrap* (`bootstrap-mode=deferred`) makes repositories lazy proxies and initialises them when the context has refreshed, while the `EntityManagerFactory` is built on a background executor; query validation still happens before the application is ready, so errors are still caught at deploy. `lazy` defers validation to first use and is for tests and local development. On one CPU the background thread competes with `main`, so the gain is small. *Trimming auto-configuration* saves less than people expect: evaluating a condition is cheap; what costs is the beans a matched auto-configuration creates. Use the conditions report to find matched configurations you do not use (JMX, an unused template engine, an unused client) and exclude those; the risk is excluding something a library relies on, which a context test catches.

**4.** *CDS* stores parsed, verified class metadata in a memory-mapped archive so the JVM skips reading and verifying those classes; Boot 3.3 adds `extract` and `spring.context.exit=onRefresh` to make the training run easy. The JDK 24+ *AOT cache* (JEP 483, `-XX:AOTCache`) extends this by also storing loaded and linked state, and later releases add profile data; it is the successor to plain CDS and uses the same train-then-run workflow. Cost: a training run in the build, and strict equality of JDK build and classpath. *Spring AOT* (`-Dspring.aot.enabled=true` on the JVM after the build plugin's AOT processing) generates code for bean definitions so less reflection and condition evaluation happen at run time; the cost is that `@Conditional` and `@Profile` decisions are frozen at build time, so one image can no longer change shape by profile. *Native image* (GraalVM) compiles the whole application ahead of time: start in tens of milliseconds and lower resident memory, at the cost of a closed-world assumption (reflection, proxies and resources must be declared; libraries must support it), multi-minute builds, a different garbage collector set, weaker tooling (agents, some profilers) and usually lower peak throughput than a warmed-up JIT. For this service I would take CDS immediately, evaluate Spring AOT, and not move a 220-entity Hibernate service to native without a strong reason.

**5.** The startup probe. It answers "has the process finished starting?" and while it has not succeeded, liveness and readiness are not evaluated. Point it at the liveness group (which returns UP once the context has refreshed and the web server is listening), set `periodSeconds` small (5 s) so a fast start is noticed quickly, and set `failureThreshold` so the product exceeds the worst observed startup with margin (here 150 s for a 95 s start, to be reduced as startup improves). After it passes, liveness can use a short threshold again because it no longer has to tolerate startup. `initialDelaySeconds` on liveness is the wrong tool: it is a fixed guess that is either too short (kill loop) or too long (slow detection of a later hang).

### What a weak answer misses

- It raises `initialDelaySeconds` instead of using a startup probe, and never measures where the time goes.
- It treats lazy initialisation as free and does not mention late failures, first-request latency or beans that are never created.
- It does not connect the 1-CPU limit to CFS throttling, collector selection and JIT compilation.
- It ignores that startup time bounds how fast autoscaling can respond, and has no budget to stop regression.
- It proposes native image without stating the closed-world and build costs.

Related: S02 (what the probes should check), S03 (the other end of the lifecycle), S04 (auto-configuration and the conditions report), J20 (CPU limits and the JVM), J35 (warm-up after start), J40 (JDK upgrades and AOT cache).

---

## S02 — A database blip restarted all eighty pods

### The 60-second answer

The liveness probe was asking the wrong question. Liveness means "is this process broken in a way only a restart can fix?"; pointing it at `/actuator/health` made it mean "is every dependency healthy?". A database failover is not fixed by restarting the application, so the probe converted a 40 s dependency outage into a fleet-wide restart, and the synchronised restart then produced a connection stampede against a primary that had just been promoted. The redesign: liveness checks only the process's own state (Boot's `livenessState`), readiness checks only whether this pod can usefully take traffic (Boot's `readinessState` plus, at most, pod-local conditions), and shared dependencies are handled inside the request path with timeouts, circuit breakers and fast 503s rather than by probes. Then remove the stampede: small `minimumIdle`, short connection timeouts, jittered reconnection, a connection pooler in front of the database, and a fault-injection test that fails the build if a database outage causes any restart.

### Mechanism from first principles

**How the restart happened.** `/actuator/health` aggregates every `HealthIndicator`, including `db` (`DataSourceHealthIndicator`, which borrows a connection and validates it). During failover, borrowing blocks for up to Hikari's `connectionTimeout` (30 s by default) while the kubelet's probe has `timeoutSeconds: 1` by default. A probe timeout is a failure. With `periodSeconds: 10` and `failureThreshold: 3` (assumed defaults):

```
t=0     primary fails; failover begins
t=1..   every pod's liveness probe times out or returns 503 (db DOWN)
t=~30   third consecutive failure on all 80 pods -> kubelet restarts all 80 containers
t=40    new primary is accepting connections
t=~75+  80 JVMs finish starting within a few seconds of each other
        80 pods x 20 connections (Hikari minimumIdle defaults to maximumPoolSize)
          = 1,600 connection attempts, each a TLS handshake + authentication + backend process
        plus startup queries (migration check, schema validation) plus the client retry backlog
t=75..  new primary saturates -> connects time out -> pools fail to initialise
        -> context refresh fails -> container exits -> CrashLoopBackOff (10s, 20s, 40s, ... 5 min)
t=14min the backoff spreads the restarts enough for the fleet to recover
```

Three properties made it fleet-wide. The dependency is shared, so the failure was perfectly correlated across pods. Liveness restarts are not rate-limited by a rollout strategy or a PodDisruptionBudget; each kubelet acts alone. And a restart discards exactly the things that were fine: warm JIT code, caches and, after the failover, connections that Hikari would have replaced by itself.

**What each probe can and cannot fix.** A probe is a control loop with one actuator:

| Probe | Actuator | Useful only when |
|---|---|---|
| Startup | Wait, then kill if the budget is exceeded | The process is still booting |
| Liveness | Kill and restart this container | A restart would repair the fault (deadlock, corrupted internal state) |
| Readiness | Remove this pod from Service endpoints | Other pods can serve the request better than this one |

A shared database being down satisfies neither condition: restarting does not help, and no other pod can do better. If all pods report unready, the Service has zero endpoints and the ingress returns 503 for everything, including endpoints that do not need the database and requests that could be served from cache.

**Why the reconnect was a stampede.** PostgreSQL creates one backend process per connection and authenticates each one (SCRAM is deliberately CPU-expensive). 1,600 near-simultaneous connects on a freshly promoted instance with cold buffers compete with the first real queries. HikariCP fills a pool on a single thread, so within one pod connects are sequential; across 80 pods they are 80-way parallel.

### Diagnosis

```bash
# 1. Prove the restarts were probe-driven and simultaneous
kubectl get events -n shop --field-selector reason=Killing --sort-by=.lastTimestamp | tail
#   Killing  Container app failed liveness probe, will be restarted     (x80 within ~10 s)
kubectl get pods -n shop -o custom-columns=NAME:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount

# 2. What does the liveness probe actually hit, and what is in it?
kubectl get deploy orders -o jsonpath='{.spec.template.spec.containers[0].livenessProbe}'
curl -s localhost:8080/actuator/health | jq '.components | keys'
#   ["db","diskSpace","kafka","ping","redis"]        <- every one of these can restart the fleet

# 3. Database side: connection storm after promotion
psql -c "select state, count(*) from pg_stat_activity group by 1"
psql -c "select now() - backend_start as age, count(*) from pg_stat_activity group by 1 order by 1 limit 5"
```

Metrics that tell the story: `kube_pod_container_status_restarts_total` (step of 80), `hikaricp.connections.pending` and `hikaricp.connections.timeout` at restart time, the database's connection-count and CPU graphs showing a vertical edge at t≈75 s, and the ingress 503 rate. In application logs the signature is `HikariPool-1 - Connection is not available, request timed out after 30000ms` before the restart and `HikariPool-1 - Exception during pool initialization` after it.

### Fix

**Immediate.** Point liveness at the liveness group and readiness at the readiness group. That alone prevents the mass restart.

```yaml
# Kubernetes
livenessProbe:
  httpGet: { path: /livez, port: 8080 }
  periodSeconds: 10
  timeoutSeconds: 2
  failureThreshold: 3
readinessProbe:
  httpGet: { path: /readyz, port: 8080 }
  periodSeconds: 5
  timeoutSeconds: 2
  failureThreshold: 2
```

```yaml
# application.yaml
management:
  endpoint:
    health:
      probes:
        enabled: true                 # automatic on Kubernetes; explicit is clearer
        add-additional-paths: true    # /livez and /readyz on the main server port
      group:
        liveness:
          include: livenessState      # nothing external, ever
        readiness:
          include: readinessState     # no shared dependencies
      show-details: when-authorized
  # db, redis, kafka indicators stay in the full /actuator/health for dashboards and alerts
```

Serving the probe paths on the main port matters: if management runs on a separate port (S05), a probe there can succeed while the main connector is out of threads.

**Liveness should fail only on self-diagnosed, unrecoverable states**, published explicitly:

```java
@Component
class ConsumerWatchdog {
    private final ApplicationEventPublisher events;
    ConsumerWatchdog(ApplicationEventPublisher events) { this.events = events; }

    void onPollLoopDead(Throwable cause) {            // e.g. the poll thread exited unexpectedly
        AvailabilityChangeEvent.publish(events, cause, LivenessState.BROKEN);
    }
}
```

**Handle the shared dependency in the request path.** Fail fast and say so:

```properties
spring.datasource.hikari.connection-timeout=2000        # do not hold request threads for 30 s
spring.datasource.hikari.validation-timeout=1000
spring.datasource.hikari.minimum-idle=2                 # grow on demand after a restart
spring.datasource.hikari.maximum-pool-size=20
spring.datasource.hikari.initialization-fail-timeout=-1 # start even if the database is briefly away
spring.datasource.hikari.max-lifetime=1800000           # Hikari applies a small random variance per connection
spring.datasource.hikari.keepalive-time=120000
# pgJDBC: bound the connect and the read so a dead primary is detected
spring.datasource.url=jdbc:postgresql://db:5432/shop?connectTimeout=2&socketTimeout=30&tcpKeepAlive=true
```

```java
@RestControllerAdvice
class DependencyDownAdvice {
    @ExceptionHandler({ CannotGetJdbcConnectionException.class, CallNotPermittedException.class })
    ResponseEntity<ProblemDetail> unavailable(Exception e) {
        ProblemDetail body = ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE, "A dependency is temporarily unavailable");
        return ResponseEntity.status(503).header(HttpHeaders.RETRY_AFTER, "5").body(body);
    }
}
```

Put a circuit breaker around database-backed operations (or simply rely on the 2 s pool timeout plus a concurrency limit) so that a request fails in milliseconds once the failure is known, and serve what can be served from cache.

**Remove the stampede structurally.** A pooler (PgBouncer, or the cloud provider's proxy) between the fleet and the database caps server-side connections and absorbs client reconnects (S16). In the application, add jitter wherever many pods would act together:

```java
@Bean
ApplicationRunner warmPool(DataSource ds) {
    return args -> {
        Thread.sleep(ThreadLocalRandom.current().nextLong(0, 15_000)); // spread first connects over 15 s
        try (Connection c = ds.getConnection()) { c.isValid(1); }
    };
}
```

With 80 pods and a 15 s window that is about 5 pods per second starting to connect, each growing from 2 idle connections instead of 20.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Liveness = process state only | A dependency outage can never restart the fleet | A pod stuck because of a dependency bug (for example a poisoned pool) is not auto-restarted | Default for every service |
| Shared dependency in readiness | Traffic stops reaching pods that cannot serve | All pods unready together = total outage, plus synchronised return | Only if the load balancer fails open or the dependency is truly pod-local |
| Dependency handled in-request (timeouts, breaker, 503) | Partial service continues; clients get honest, fast errors | Every endpoint needs a defined degraded behaviour | Shared databases, caches, brokers |
| Small `minimumIdle` | Gentle ramp after restart or failover | First requests after idle periods pay connection setup | Fleets large relative to database capacity |
| Fixed-size pool (`minimumIdle = max`) | Predictable latency, Hikari's own recommendation | Maximum reconnect storm | Few pods, or a pooler in front |
| Pooler in front of the database | Caps and smooths connections for the whole fleet | Another component; transaction-mode restrictions (S16) | Hundreds of pods or frequent scaling |

### How the fix itself can fail

- **A genuinely wedged pod is no longer restarted.** With dependencies out of liveness, a pool that never recovers (stale DNS, a driver bug) leaves the pod alive and failing. Guardrail: alert on per-pod error rate and pool timeouts; let a watchdog publish `LivenessState.BROKEN` only for conditions that are provably local and persistent (for example no successful borrow for 10 minutes while peers succeed).
- **`initialization-fail-timeout=-1` hides a wrong password.** The application starts and then fails every request. Guardrail: a readiness-gated first connection attempt with retries and a clear log line, plus deploy verification that checks a real query.
- **Fast 503s cause client retry storms.** Guardrail: `Retry-After`, client-side backoff with jitter and retry budgets.
- **Readiness flapping.** If any pod-local check is slow, pods oscillate in and out of rotation. Guardrail: health checks must be cheap and bounded; cache indicator results for a few seconds.
- **Jitter delays readiness on a normal deploy.** Fifteen seconds per pod lengthens rollouts. Guardrail: apply the jittered warm-up without blocking readiness, since the pool grows on demand anyway.

### Follow-ups

**1.** Startup: "has this process finished initialising?" (action: keep waiting, then kill if the budget runs out). Liveness: "is this process in a state it cannot leave without a restart?" such as a deadlock or a dead internal loop (action: restart). Readiness: "should this particular pod receive traffic right now?" (action: remove from endpoints, no restart). A useful test for any proposed check: name the action the probe triggers and ask whether that action repairs the condition being checked.

**2.** By default, none of the shared ones. A dependency belongs in readiness only if its failure is likely to be local to this pod and peers are likely to be healthy, so that shifting traffic helps: the pod's own warm-up (caches loaded, JIT warm-up done), its own initialisation of a required local resource, or a deliberate drain (`ReadinessState.REFUSING_TRAFFIC` during shutdown). A database, cache cluster, broker or identity provider that every pod shares fails for everyone at once, and readiness then removes the whole service. The usual objection is "but the pod cannot do anything without the database": then it should answer 503 quickly, which gives the client the same information without tearing down routing, and keeps health endpoints, cached reads and unaffected routes alive.

**3.** Boot models two independent states. `LivenessState` is `CORRECT` or `BROKEN`; `ReadinessState` is `ACCEPTING_TRAFFIC` or `REFUSING_TRAFFIC`. Boot moves readiness to accepting after runners complete and to refusing when the context starts closing; application code changes them with `AvailabilityChangeEvent.publish`. They are exposed as health indicators `livenessState` and `readinessState`, and health groups `liveness` and `readiness` (paths `/actuator/health/liveness` and `/actuator/health/readiness`, plus `/livez` and `/readyz` with additional paths enabled) contain only those by default. External indicators are deliberately not in the liveness group. You can add indicators with `management.endpoint.health.group.readiness.include=readinessState,myLocalCheck`; the discipline is to add only pod-local ones. The full `/actuator/health` remains the place for `db`, `redis` and the rest, consumed by monitoring rather than by the kubelet.

**4.** Decide per dependency what the service does without it, and keep pods in rotation. Options in order of preference: serve from cache or a stale read model; serve a reduced response; queue writes durably for later if the business allows; otherwise fail fast with 503 and `Retry-After`. Put a circuit breaker around the dependency so threads are not consumed waiting, and bound concurrency so the queue of waiting requests does not exhaust memory. At the routing layer, prefer load balancers that fail open when every backend is unhealthy (Envoy's panic threshold, some cloud load balancers), because "all unhealthy" nearly always means the health check is wrong or the cause is shared. Alert on the dependency itself and on the error rate; do not use pod health as the alerting signal for a shared outage.

**5.** Several layers. Do not restart in the first place (the liveness fix), because Hikari replaces broken connections lazily, a few at a time, as requests need them. Keep `minimumIdle` low so that a restarted or recovering pod opens connections on demand. Use short `connectionTimeout` and driver `connectTimeout` so attempts against a dead primary fail in seconds and do not pile up. Add jitter to anything that fires on a shared trigger: startup warm-up, retry backoff, `maxLifetime` (Hikari already randomises this slightly). Put a pooler between application and database so server connections are reused across client reconnects. On the database side, limit per-role connections and keep `max_connections` at a value the server can actually sustain so excess is refused quickly rather than accepted and thrashed. Finally, limit how many pods can restart together for other reasons (rollout `maxSurge`/`maxUnavailable`, PodDisruptionBudgets), and rehearse: kill the primary in staging under load and assert that restarts are zero and reconnection takes less than a stated number of seconds. D20 covers the client-side failover settings (DNS caching, TCP keep-alive) in detail.

### What a weak answer misses

- It moves the database check from liveness to readiness and stops, replacing a restart storm with a total endpoint removal.
- It does not state which action each probe triggers, so it cannot reason about which checks belong where.
- It ignores the probe `timeoutSeconds` versus Hikari `connectionTimeout` interaction that makes the health endpoint itself hang.
- It has no plan for the reconnect stampede: pool `minimumIdle`, jitter, pooler, connect timeouts.
- It never tests the behaviour with fault injection, so the next indicator added to the classpath (Redis, Kafka) reintroduces the problem.

Related: S01 (startup probe), S03 (readiness during shutdown), S16 (pool sizing and poolers), S32 (synchronised refresh as the same stampede), D20 (application recovery after failover), J02 (admission control in front of the database).

---

## S03 — Every rolling deploy produces a burst of 502s

### The 60-second answer

Pod termination in Kubernetes is two things that happen concurrently and are not coordinated: the kubelet sends SIGTERM to the container, and the control plane removes the pod's address from EndpointSlices, which kube-proxy, the ingress controller and any cloud load balancer then apply at their own pace. For a few seconds the pod has been told to stop while traffic is still being routed to it. With `server.shutdown=immediate` (the default before Boot 3.4) Tomcat closes at once, so in-flight requests are cut (`ClosedChannelException`, 502) and new ones are refused (502); the Kafka listener is stopped mid-batch before committing offsets, so the next owner of the partition re-processes those records. The fix is a sequence with a time budget: a `preStop` sleep so the pod keeps serving until routing has converged, then graceful shutdown so in-flight requests finish and listeners stop at a record boundary and commit, all of it fitting inside `terminationGracePeriodSeconds` with margin, and verified by deploying under load.

### Mechanism from first principles

**The race.** `kubectl rollout` deletes a pod. From that moment:

```
API server: pod.deletionTimestamp set  (grace-period clock starts: 30 s)
     |
     +--> kubelet (this node)                     +--> EndpointSlice controller
     |      preStop hook (none today)             |      pod marked terminating / not ready
     |      SIGTERM to PID 1            t+~0.1 s  |      kube-proxy on every node rewrites rules   t+0.2..2 s
     |      JVM shutdown hook                     |      ingress controller reloads upstreams      t+1..5 s
     |      context.close()                       |      cloud LB deregisters target               t+5..20 s
     |      Tomcat stops                t+~0.3 s  |
     |                                            v
     |   <------ window: traffic still arrives at a server that has stopped ------>
     v
   t+30 s  SIGKILL if the process is still running
```

Nothing makes the left column wait for the right column. The 1–2% errors for about 20 s are that window multiplied by the number of pods being replaced in sequence.

**Three failure signatures, three causes.**

| Symptom | Cause |
|---|---|
| 502 with "connection refused" in the ingress log | New request routed to a pod whose listener has already closed |
| 502 "upstream prematurely closed" / client `ClosedChannelException` | In-flight request cut by immediate shutdown, or a request sent on an idle keep-alive connection the server was closing |
| Kafka records processed twice | Listener stopped (or process killed) after processing but before committing offsets; after the rebalance the new owner starts from the last committed offset |

**What Boot does on SIGTERM.** The JVM runs Boot's shutdown hook, which closes the application context. Boot publishes `ReadinessState.REFUSING_TRAFFIC`, then stops `SmartLifecycle` beans in phases, highest phase value first, each phase bounded by `spring.lifecycle.timeout-per-shutdown-phase` (default 30 s). Spring Kafka listener containers sit in a very late-starting, early-stopping phase, and the web server's graceful shutdown is also among the earliest phases to stop; then the web server itself stops, then singletons (pools, producers) are destroyed. The timeouts are per phase and phases are sequential, so the worst case is the sum, not 30 s.

**The arithmetic of the budget.** With the defaults and a naive fix: `preStop` 10 s + one phase timeout of 30 s = 40 s > grace period 30 s. The kubelet sends SIGKILL at 30 s, in the middle of the drain. The budget must be designed top-down:

```
terminationGracePeriodSeconds = 60
  preStop sleep                      10 s   routing converges; app serves normally
  listener containers stop          <=15 s  finish current record, commit, leave group
  HTTP graceful shutdown            <=20 s  in-flight requests complete
  bean destruction (pools, flush)    ~3 s
  margin                             12 s
```

### Diagnosis

```bash
# 1. How did the container die?
kubectl get pod orders-abc -o jsonpath='{.status.containerStatuses[0].lastState.terminated}'
#   exitCode 143 = exited on SIGTERM (good)      exitCode 137 = SIGKILL (ran out of grace period)

# 2. Did the JVM receive SIGTERM at all? PID 1 must be java, not a shell.
kubectl exec orders-abc -- cat /proc/1/cmdline | tr '\0' ' '
#   "sh -c java -jar app.jar"  -> the shell does not forward SIGTERM; the JVM is SIGKILLed at 30 s

# 3. Ingress view of the window (NGINX ingress error log)
kubectl logs -n ingress deploy/ingress-nginx-controller | grep -E 'connect\(\) failed|prematurely closed'
#   connect() failed (111: Connection refused) while connecting to upstream ... 10.2.3.4:8080
#   upstream prematurely closed connection while reading response header from upstream

# 4. Application view
kubectl logs orders-abc --previous | grep -iE 'graceful|shutdown'
#   Commencing graceful shutdown. Waiting for active requests to complete
#   Graceful shutdown complete                  (or: ...aborted with one or more requests still active)
```

For Kafka: compare the consumer group's committed offset before and after a pod stops (`kafka-consumer-groups.sh --describe --group orders`), and look for the same key processed by two different pods within the rebalance window. Then reproduce on demand: run a constant-rate load (for example `k6` at 200 requests per second with a mix of 50 ms and 3 s requests) and execute `kubectl rollout restart deploy/orders`; the acceptance criterion is zero non-2xx responses and zero duplicate side effects.

### Fix

**Immediate mitigation:** add the `preStop` sleep and enable graceful shutdown. **Durable:** the full budget below, plus idempotent consumers.

```yaml
spec:
  terminationGracePeriodSeconds: 60
  containers:
  - name: app
    lifecycle:
      preStop:
        exec:
          command: ["sh", "-c", "sleep 10"]   # newer Kubernetes also has a native `sleep: {seconds: 10}` action
```

```dockerfile
# exec form so the JVM is PID 1 and receives SIGTERM
ENTRYPOINT ["java", "-jar", "/app/orders.jar"]
```

```properties
server.shutdown=graceful                                  # default from Boot 3.4; set explicitly on older versions
spring.lifecycle.timeout-per-shutdown-phase=20s

# Kafka listeners: stop at a record boundary instead of finishing the whole polled batch
spring.kafka.listener.immediate-stop=true                 # verify the property for your Boot version
spring.kafka.consumer.max-poll-records=50                 # bounds work between commits

# Executors: let running tasks finish, within a bound
spring.task.execution.shutdown.await-termination=true
spring.task.execution.shutdown.await-termination-period=15s
spring.task.scheduling.shutdown.await-termination=true
spring.task.scheduling.shutdown.await-termination-period=15s
```

Listener-side settings that are not Boot properties:

```java
@Bean
ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory(
        ConsumerFactory<String, OrderEvent> cf) {
    var f = new ConcurrentKafkaListenerContainerFactory<String, OrderEvent>();
    f.setConsumerFactory(cf);
    f.getContainerProperties().setShutdownTimeout(15_000);          // default 10 s
    f.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD); // commit per record
    return f;
}
```

`AckMode.RECORD` narrows the duplicate window to one record at the cost of a commit per record; with the default `BATCH` mode plus `immediate-stop` the container still commits what it has processed when it stops cleanly. Neither removes duplicates after a hard kill, so the handler must be idempotent (a processed-message table keyed by event ID in the same transaction as the side effect; D32).

**Scheduled work.** Short jobs: wait for them (`await-termination`). Long jobs: make them check for shutdown and checkpoint.

```java
@Component
class ReconcileJob implements SmartLifecycle {
    private volatile boolean running = true;
    @Scheduled(fixedDelay = 60_000)
    void run() {
        for (Batch b : batches()) {
            if (!running) return;        // stop at a safe boundary; the next pod resumes from the checkpoint
            process(b); checkpoint(b);
        }
    }
    @Override public void start() { running = true; }
    @Override public void stop()  { running = false; }
    @Override public boolean isRunning() { return running; }
}
```

**Deployment settings that reduce the blast radius:** `maxUnavailable: 0`, `maxSurge: 25%`, and `minReadySeconds: 10` so a new pod is proven before an old one is removed.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `preStop` sleep (5–15 s) | Covers endpoint propagation without application changes | Every pod termination is that much slower; a guess, not a signal | Always, sized from measured propagation |
| Graceful shutdown with phase timeout | In-flight requests complete | Long requests delay deploys; must fit in the grace period | Always |
| Longer `terminationGracePeriodSeconds` | Room for slow requests and batches | Slower rollouts and node drains; spot/preemptible nodes may not honour it | When p99.9 request time or batch time needs it |
| `AckMode.RECORD` | At most one record redelivered on clean stop | Commit per record lowers throughput | Low-volume, expensive side effects |
| Small `max.poll.records` | Short, predictable drain | More polls and commits | Slow per-record processing |
| Mesh or proxy-managed draining | Connection draining for all protocols, uniform | Operating a mesh | Many services with long-lived connections |

### How the fix itself can fail

- **Budget overrun.** `preStop` + phase timeouts exceed the grace period and SIGKILL lands mid-drain (exit 137). Guardrail: a deploy check that fails if any container terminated with 137; keep the sum under the grace period by construction.
- **The sleep is too short for a slow load balancer.** Cloud load balancers with deregistration delays of tens of seconds keep sending traffic. Guardrail: measure propagation (time from deletion to last request received) and size the sleep from data; align the load balancer's deregistration delay.
- **A request longer than the phase timeout.** It is aborted anyway. Guardrail: request timeouts shorter than the drain budget; move long work to asynchronous jobs (S38).
- **Listeners stop before HTTP requests that produce to Kafka have finished.** Producers are destroyed later than listeners, so this ordering is safe, but custom `SmartLifecycle` phases can invert it. Guardrail: document phases; test shutdown with in-flight requests that publish.
- **`@Scheduled` job blocks shutdown for its full await period on every deploy.** Guardrail: cooperative cancellation as above.

### Follow-ups

**1.** In order on the node: the pod gets a deletion timestamp and enters Terminating; the kubelet runs the `preStop` hook to completion (its time counts against the grace period); the kubelet sends SIGTERM to PID 1 of each container; the application shuts down; when the grace period expires the kubelet sends SIGKILL. In parallel, starting at the same instant as the first step: the EndpointSlice controller marks the pod as terminating and not ready, kube-proxy on every node removes it from Service routing, ingress controllers and service meshes update their upstream lists, cloud load balancers deregister the target, and DNS for headless Services changes. Those consumers learn about the change through watches and apply it with their own latencies. There is no acknowledgement back to the kubelet, which is the whole problem.

**2.** With `server.shutdown=graceful`, when the context closes Boot tells the web server to stop taking new work and then waits, up to `spring.lifecycle.timeout-per-shutdown-phase`, for active requests to finish. Tomcat, Jetty and Reactor Netty stop accepting new requests at the network layer (new connections are refused); Undertow accepts and answers 503. Requests already being processed run to completion and their responses are written; if the timeout expires with requests still active, Boot logs that the graceful shutdown was aborted and proceeds to stop the server, cutting them. It does not delay the start of shutdown and does not know about load balancers, which is why it is necessary and not sufficient.

**3.** Because graceful shutdown starts refusing connections immediately on SIGTERM, while the routing layer still lists the pod for some seconds. Requests routed in that window hit a closed listener: connection refused, which the ingress turns into 502 (and only retries elsewhere for some methods and error classes). The sleep delays SIGTERM so the application is completely normal during the propagation window; by the time it starts refusing, nothing is sending. Changing readiness inside the application does not replace the sleep, because endpoint removal already began at deletion and the remaining delay is propagation, not detection. The honest caveat: the sleep is a fixed estimate of an unbounded asynchronous process, so measure it and keep some retry capability at the ingress for idempotent requests.

**4.** Kafka listener containers should stop fetching, finish the record in hand (or the current batch if batches are short), commit the offsets of what was processed, and close the consumer so it leaves the group and the partitions are reassigned at once instead of after the session timeout. That requires the container's stop to complete inside its shutdown timeout, which in turn requires bounded per-record work and a bounded batch (`max.poll.records`). Because SIGKILL, out-of-memory kills and node loss can never be drained, the listener must be idempotent regardless; clean shutdown only reduces how often idempotency is exercised. For rolling deploys of large groups, cooperative rebalancing reduces stop-the-world reassignments. `@Scheduled` tasks should not be started after shutdown begins; running ones get a bounded wait (`spring.task.scheduling.shutdown.await-termination*`), and anything longer than that bound must be interruptible and resumable from a checkpoint. J34 covers the executor mechanics.

**5.** Endpoint removal only affects new connections. A client or proxy with an established keep-alive connection keeps using it, so the terminating pod continues to receive requests on it, even during the `preStop` sleep. For HTTP/1.1 the server must end those connections deliberately: respond with `Connection: close` once draining, and keep the server's idle keep-alive timeout longer than the proxy's upstream idle timeout so the proxy, not the server, closes idle connections (otherwise a request can be written onto a connection the server is closing, giving a reset and a 502). For HTTP/2 and gRPC the server sends GOAWAY, lets in-flight streams finish and refuses new ones; a `maxConnectionAge` with a grace period bounds how long any connection lives, which also rebalances load after scale-out. WebSockets and server-sent events never "complete": send a close frame (code 1001, going away) at the start of the drain, have clients reconnect with jitter to avoid a reconnection wave, and size the grace period for the close handshake rather than the session. Clients should treat a reset on a reused connection as retryable for idempotent requests. Where there are many such services, a sidecar or mesh that drains connections uniformly is cheaper than per-application code.

### What a weak answer misses

- It says "enable graceful shutdown" and does not explain that SIGTERM and endpoint removal are concurrent, so it cannot justify the `preStop` sleep.
- It never adds up `preStop` + phase timeouts against the grace period, and so creates a SIGKILL in the middle of the drain.
- It ignores the shell-as-PID-1 case in which the JVM never receives SIGTERM.
- It treats Kafka duplicates as a shutdown bug only, without requiring idempotent processing for the kills that cannot be drained.
- It forgets established keep-alive, HTTP/2 and WebSocket connections, which endpoint removal does not move.

Related: S01 and S02 (probes and availability states), S35 (listener design, rebalances, acknowledgement modes), S38 (long requests as jobs), J34 (deploys dropping in-flight executor work), D32 (exactly-once claims and idempotent consumers).

---

## S04 — Adding one dependency changed production behaviour

### The 60-second answer

Boot's auto-configuration is a function of three inputs: what is on the classpath, which beans already exist, and what properties are set. Adding a jar changes the first input, so behaviour can change with no code change in the service. Here, `spring-boot-starter-security` arriving transitively satisfied `@ConditionalOnClass` for the security auto-configuration, which installs a default filter chain that requires authentication for every request (401). The date format changed because the JSON stack changed underneath the service, most likely a library-supplied `ObjectMapper` bean making Boot's customised one back off through `@ConditionalOnMissingBean`. And the library contributed a second `DataSource` under one profile, so injection by type became ambiguous. The immediate fix is to read the conditions report, exclude the unwanted transitive modules and pin the beans the service owns. The durable fix is to treat the resolved classpath and the set of matched auto-configurations as reviewed artefacts: a platform Bill of Materials (BOM), dependency locking with lockfile diffs in pull requests, and context tests that fail when the shape of the application changes.

### Mechanism from first principles

**How auto-configuration is loaded.** `@SpringBootApplication` includes `@EnableAutoConfiguration`, which imports `AutoConfigurationImportSelector`. That selector:

1. Reads candidate class names from every jar's `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` (Boot 2.7+; the only mechanism in 3.x).
2. Removes exclusions (`spring.autoconfigure.exclude`, `@SpringBootApplication(exclude = ...)`).
3. Filters cheaply using precomputed metadata (`META-INF/spring-autoconfigure-metadata.properties`): candidates whose `@ConditionalOnClass` classes are absent are dropped without loading them.
4. Sorts the rest by `@AutoConfiguration(before = ..., after = ...)` and `@AutoConfigureOrder`.
5. Hands them to the container as a *deferred* import: they are processed after all of the application's own `@Configuration` classes and component-scanned beans have been registered.

Step 5 is what makes back-off work. By the time `@ConditionalOnMissingBean(ObjectMapper.class)` is evaluated, user-defined beans are already known, so "the application's bean wins" is deterministic. Between auto-configurations it depends on ordering, which is why `before`/`after` exist and why `@ConditionalOnBean`/`@ConditionalOnMissingBean` are only reliable inside auto-configuration classes.

```
classpath jars ──> *.AutoConfiguration.imports ──> candidates (~150)
                                                      │  exclude list
                                                      │  OnClass filter (metadata, no class loading)
                                                      v
user @Configuration + scanned beans registered ──> ordered auto-configurations processed
                                                      │  @ConditionalOnClass / OnProperty / OnWebApplication
                                                      │  @ConditionalOnMissingBean / OnBean / OnSingleCandidate
                                                      v
                                              bean definitions (+ conditions report)
```

**The three symptoms.**

- *401 everywhere.* With Spring Security classes present and no user-defined `SecurityFilterChain`, Boot registers a default chain: every request must be authenticated, with form login and HTTP Basic, and a generated user whose password is logged at startup ("Using generated security password"). A JSON client gets 401. Nothing in the service asked for it; the class simply became loadable.
- *Date format.* Boot's `JacksonAutoConfiguration` builds an `ObjectMapper` with Boot's defaults (notably `WRITE_DATES_AS_TIMESTAMPS` disabled, so `java.time` values serialise as ISO-8601 strings) and applies `spring.jackson.*`. That bean is `@ConditionalOnMissingBean`. If the new library (or its auto-configuration, ordered earlier) declares any `ObjectMapper` bean, Boot's backs off and the application serialises with a plain mapper: dates become numeric timestamps or arrays. Two other candidates to rule out: a different Jackson version won dependency resolution, or a second JSON library (Gson, JSON-B) was selected as the HTTP message converter through `spring.mvc.converters.preferred-json-mapper`. Jackson stays preferred by default when several are present, so the mere presence of Gson is the least likely cause.
- *Second `DataSource` in one profile.* `DataSourceAutoConfiguration` only creates a pooled `DataSource` if none exists. The library's configuration, active under one profile or property, adds its own. Depending on ordering either both exist (injection by type fails with `NoUniqueBeanDefinitionException`) or Boot's backs off and the service silently uses the wrong one. Downstream auto-configurations guarded by `@ConditionalOnSingleCandidate(DataSource.class)` (JPA, `JdbcTemplate`, transaction manager) may also quietly disappear, which is worse than the exception.

### Diagnosis

```bash
# 1. What changed on the classpath? Compare the resolved graph before and after.
./gradlew dependencies --configuration runtimeClasspath > after.txt
git stash && ./gradlew dependencies --configuration runtimeClasspath > before.txt && git stash pop
diff before.txt after.txt | grep -E '^[<>]' | grep -E 'starter|autoconfigure|jackson|gson'

# 2. Who brought it in?
./gradlew dependencyInsight --dependency spring-boot-starter-security --configuration runtimeClasspath
#   org.springframework.boot:spring-boot-starter-security:3.3.5
#   \--- com.acme:pdf-renderer:2.3.1
#        \--- runtimeClasspath
# Maven: mvn dependency:tree -Dincludes=org.springframework.boot:spring-boot-starter-security

# 3. What did Boot configure, and why?
java -jar app.jar --debug 2>&1 | sed -n '/CONDITIONS EVALUATION REPORT/,/Unconditional classes/p'
#   Positive matches:
#     SecurityAutoConfiguration matched:
#       - @ConditionalOnClass found required class 'org.springframework.security.authentication.DefaultAuthenticationEventPublisher'
#   Negative matches:
#     JacksonAutoConfiguration.JacksonObjectMapperConfiguration#jacksonObjectMapper:
#       Did not match:
#         - @ConditionalOnMissingBean (types: com.fasterxml.jackson.databind.ObjectMapper) found beans of type ... pdfObjectMapper
```

At run time the same information is at `/actuator/conditions` (positive and negative matches per context) and `/actuator/beans` (which class and resource defined each bean). For the profile-specific failure, start with that profile and `--debug`; the exception message lists the competing bean names, and `/actuator/beans` gives their origin.

### Fix

**Immediate.** Remove what the service did not ask for, at the build level, and state ownership of the beans that matter.

```groovy
dependencies {
    implementation('com.acme:pdf-renderer:2.3.1') {
        exclude group: 'org.springframework.boot', module: 'spring-boot-starter-security'
        exclude group: 'com.google.code.gson',     module: 'gson'
    }
}
```

```properties
# belt and braces while the dependency is being fixed upstream
spring.autoconfigure.exclude=\
  org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration,\
  org.springframework.boot.autoconfigure.security.servlet.UserDetailsServiceAutoConfiguration
spring.mvc.converters.preferred-json-mapper=jackson
```

```java
@Configuration(proxyBeanMethods = false)
class OwnedInfrastructure {
    @Bean @Primary
    @ConfigurationProperties("spring.datasource.hikari")
    HikariDataSource dataSource(DataSourceProperties props) {       // the service's DataSource, explicitly primary
        return props.initializeDataSourceBuilder().type(HikariDataSource.class).build();
    }

    @Bean @Primary
    ObjectMapper objectMapper(Jackson2ObjectMapperBuilder builder) { // built with Boot's defaults and spring.jackson.*
        return builder.build();
    }
}
```

Excluding auto-configuration by property is a stopgap: if the service later needs security, the exclusion silently leaves it unprotected. Removing the jar is the real fix.

**Durable: classpath governance.**

```groovy
// platform BOM project (java-platform plugin), consumed by all 200 services
dependencies {
    api platform("org.springframework.boot:spring-boot-dependencies:3.3.5")
    constraints {
        api "com.acme:pdf-renderer:2.3.1"
    }
}

// every service
dependencies { implementation platform("com.example.platform:platform-bom:2026.11.0") }
dependencyLocking { lockAllConfigurations() }      // ./gradlew dependencies --write-locks; lockfile committed
configurations.configureEach {
    exclude group: 'commons-logging', module: 'commons-logging'   // fleet-wide bans live in a convention plugin
}
```

The committed lockfile turns "a transitive dependency appeared" into a visible diff in the pull request. A CI step flags any newly resolved artefact whose name matches `*-starter*` or `*-autoconfigure*` for explicit approval.

**Durable: tests on the application's shape.**

```java
@SpringBootTest
@AutoConfigureMockMvc
class ApplicationShapeTest {
    @Autowired ConfigurableApplicationContext ctx;
    @Autowired MockMvc mvc;

    @Test void exactlyOneDataSourceAndObjectMapper() {
        assertThat(ctx.getBeansOfType(DataSource.class)).hasSize(1);
        assertThat(ctx.getBeansOfType(ObjectMapper.class)).hasSize(1);
    }

    @Test void matchedAutoConfigurationsAreTheApprovedSet() throws Exception {
        var report = ConditionEvaluationReport.get(ctx.getBeanFactory());
        Set<String> matched = report.getConditionAndOutcomesBySource().entrySet().stream()
                .filter(e -> !e.getKey().contains("#") && e.getValue().isFullMatch())
                .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new));
        Set<String> approved = new TreeSet<>(Files.readAllLines(Path.of("src/test/resources/autoconfig.approved")));
        assertThat(matched).isEqualTo(approved);      // a new starter fails here until the file is updated in review
    }

    @Test void publicEndpointStaysPublicAndDatesStayIso() throws Exception {
        mvc.perform(get("/api/orders/42"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.createdAt").value(matchesPattern("\\d{4}-\\d{2}-\\d{2}T.*")));
    }
}
```

Run the shape test once per deployable profile, since the `DataSource` failure appeared in only one.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Exclude the transitive module in the build | Removes the cause | Must be repeated per consumer unless centralised; the library may need it at run time | Immediately, and as a fleet rule for known offenders |
| `spring.autoconfigure.exclude` | Quick, no build change | Hides a jar that is still present; can disable something needed later | Stopgap only |
| Explicit `@Primary` beans for owned infrastructure | Deterministic regardless of classpath | The service now owns configuration Boot used to manage | DataSource, ObjectMapper, security chain |
| Platform BOM + locking | Fleet-wide version control, reviewable diffs | Platform team becomes a release bottleneck; lockfile churn | Any organisation with more than a handful of services |
| Approved-set test of auto-configurations | Any change in shape is a conscious decision | Fails on every Boot upgrade until re-approved | Services where surprise changes are expensive |
| Custom platform starter | Secure, consistent defaults everywhere | A badly written starter is itself the surprise | Cross-cutting concerns shared by most services |

### How the fix itself can fail

- **Excluding a module the library really calls** produces `NoClassDefFoundError` at run time on the PDF path only. Guardrail: an integration test that exercises the library after exclusion.
- **Stale exclusions.** A property-level exclusion of security survives the day someone adds security on purpose; the service ships open. Guardrail: prefer removing the jar; test that protected endpoints return 401 without credentials once security is intended.
- **Approved-list fatigue.** If the snapshot changes on every upgrade, people approve without reading. Guardrail: generate the diff into the pull request and require the platform team's review only for additions of security, data or web auto-configurations.
- **BOM lag.** Services pin around the BOM to get a fix, and the fleet diverges. Guardrail: a fast-track process for security updates and a report of overrides.
- **`@Primary` hides a second bean that should not exist.** Guardrail: the bean-count assertion above, not only `@Primary`.

### Follow-ups

**1.** Each auto-configuration class and bean method carries conditions evaluated when bean definitions are registered. `@ConditionalOnClass`/`OnMissingClass` test the classpath and are evaluated first and cheaply. `@ConditionalOnProperty`, `@ConditionalOnWebApplication` and `@ConditionalOnResource` test the environment. `@ConditionalOnBean`, `@ConditionalOnMissingBean` and `@ConditionalOnSingleCandidate` test the bean factory as it is at that moment, so they depend on what has been registered earlier. User configuration is always earlier (auto-configuration is a deferred import), which gives the "define your own bean and Boot backs off" contract. Among auto-configurations, order is declared with `@AutoConfiguration(before/after)` and `@AutoConfigureOrder`; for example the JPA auto-configuration runs after the `DataSource` one so its `@ConditionalOnSingleCandidate(DataSource.class)` sees the result. Ordering affects only the order of bean definition registration, not bean instantiation.

**2.** At startup: `--debug` (or `debug=true`) prints the conditions evaluation report with positive matches, negative matches and the reason for each, plus exclusions and unconditional classes. At run time: `/actuator/conditions` gives the same report, `/actuator/beans` lists every bean with its type, scope, dependencies and defining resource, `/actuator/configprops` and `/actuator/env` show bound properties and where each value came from, and `/actuator/mappings` shows the filter chains and handler mappings (useful for the 401). In tests, `ConditionEvaluationReport.get(beanFactory)` exposes the report programmatically. On the build side, `dependencyInsight` or `mvn dependency:tree` answers "which jar caused that class to be present".

**3.** Centralise versions and make changes visible. A platform BOM that imports `spring-boot-dependencies` and adds constraints for in-house and third-party libraries, so services declare dependencies without versions. Dependency locking (Gradle lockfiles; in Maven, the enforcer plugin with `dependencyConvergence` and `bannedDependencies`) so the resolved graph is committed and diffed. A convention plugin, applied by every service, that carries fleet-wide exclusions and bans (duplicate logging bridges, a second JSON library, starters that must never arrive transitively). Automated update pull requests (Renovate or Dependabot) grouped by BOM release, so upgrades are small and frequent. A software bill of materials per build, stored centrally, so "which services have artefact X at version Y" is a query and not a week of work. And a rule for library authors inside the company: libraries depend on `spring-boot-autoconfigure` and specific modules as optional or compile-only, never on starters.

**4.** When the same wiring is copied across many services and getting it wrong has a cost: observability set-up, security defaults (S05, S29), standard HTTP client configuration, the health-probe model from S02. Rules for a good one: split into an `autoconfigure` module and a thin starter that only declares dependencies; name it `acme-spring-boot-starter-x`, not `spring-boot-starter-x`; register through the `AutoConfiguration.imports` file and never rely on component scanning; guard every bean with `@ConditionalOnMissingBean` so applications can override; guard on classes and on an `enabled` property so it can be switched off; bind typed `@ConfigurationProperties` under one prefix and ship metadata for IDE completion; declare ordering relative to Boot's auto-configurations explicitly; keep heavy or opinionated third-party dependencies optional; do not define broad beans such as `ObjectMapper`, `DataSource` or a catch-all `SecurityFilterChain` unless that is the starter's stated purpose; and test with `ApplicationContextRunner` for each case (class present or absent via `FilteredClassLoader`, user bean present, property off). Version it with the BOM and write release notes, because a starter change is a change to 200 services.

**5.** Four gates. The lockfile diff in the pull request shows the new starter by name, and a CI rule requires explicit approval for new `*-starter` or `*-autoconfigure` artefacts. The shape test fails because the matched auto-configuration set changed and because there are two `DataSource` or `ObjectMapper` beans. Behavioural tests fail: an unauthenticated request to a public endpoint returns 401, and a JSON contract test (or consumer-driven contract, S37) sees a number where it expects an ISO string. And the context must start under every deployable profile, which catches the profile-only bean conflict. None of these needs to know about this specific library; they detect the class of change.

### What a weak answer misses

- It describes auto-configuration as "magic based on the classpath" without the deferred-import ordering that makes back-off deterministic.
- It fixes the symptom with `spring.autoconfigure.exclude` and leaves the unwanted jar on the classpath.
- It does not consider `@ConditionalOnSingleCandidate` back-off, where a second bean makes other auto-configurations vanish silently.
- It has no fleet-level control: no BOM, no locking, no visibility of transitive changes in review.
- It relies on reviewers to notice, instead of tests that fail when the application's shape changes.

Related: S01 (trimming auto-configuration for startup), S05 (secure defaults in a platform starter), S30 (silent posture changes on upgrade), S37 (contract tests that would catch the date change), J40 (fleet-wide upgrade mechanics).

---

## S05 — The actuator endpoint on the public internet

### The 60-second answer

This is a data breach until proven otherwise, not a misconfiguration ticket. A heap dump is a copy of everything the process had in memory: database passwords, JSON Web Token (JWT) signing keys, cloud credentials, session tokens and customer records. It has been downloadable by anyone for two years, which is longer than most access-log retention, so I cannot prove nobody took it and must assume somebody did. First hour: declare an incident, block `/actuator` at the edge within minutes (no deploy needed), preserve access logs before anything is restarted or rotated away, scope who fetched what, and start the legal and privacy clock with the security team. Then rotate every secret the process could see, in an order driven by blast radius, after containment so the new secrets do not leak the same way. The design fix is that management endpoints are never on the public listener: separate management port that is not in the Service or ingress, a network policy, authentication on anything beyond health, minimal exposure, the heap-dump endpoint disabled, secure defaults shipped in the platform starter, a fleet scan, and credentials that are short-lived enough that a dump ages out quickly.

### Mechanism from first principles

**Why it was reachable.** By default actuator endpoints are served by the same embedded server and port as the application, under `/actuator`. The ingress routes `/` on `api.example.com` to that port, so every path the application serves is public unless something denies it. Boot's default is to expose only `health` over HTTP; `management.endpoints.web.exposure.include=*` overrode that and exposed every enabled endpoint. Either Spring Security was absent or its rules permitted `/actuator/**`.

```
Internet ──> ingress (host api.example.com, path /) ──> Service :80 ──> pod :8080
                                                                        ├─ /api/**            application
                                                                        └─ /actuator/**       env, heapdump, threaddump,
                                                                                               loggers, mappings, beans, ...
```

**What each endpoint gives an attacker.**

| Endpoint | Exposure |
|---|---|
| `heapdump` | An HPROF file of all live objects: every secret in use (pool configuration, key material, cached credentials of the cloud SDK), HTTP sessions, in-flight request bodies, cached entities with personal data. Extracted with `strings` or any heap analyser in minutes |
| `env`, `configprops` | Property names, sources and structure. Boot 3 masks all values by default (`show-values=never`); Boot 2 masked only keys matching patterns such as `password` or `secret`, so credentials embedded in URLs leaked. Even masked, it is a map of the system |
| `threaddump`, `mappings`, `beans`, `conditions` | Internal structure, library versions, hidden endpoints: reconnaissance |
| `loggers` (POST) | Raise log levels to DEBUG to make the application log secrets or to degrade it |
| `shutdown` (if enabled), `refresh`, `gateway`, `env` POST (with Spring Cloud) | State-changing; some have been stepping stones to remote code execution in past vulnerabilities |

**Why "it was only reachable, we saw no abuse" is not a defence.** Suppose access logs are kept for 90 days and exposure lasted about 730 days. At best, logs cover 12% of the window. The decision rule is therefore: every secret present in any heap of this service during two years is compromised, and every data subject whose records could be in memory is potentially affected.

### Diagnosis

Evidence first, then scope. Do these before restarting pods or changing keys, because both destroy evidence and alert an attacker.

```bash
# 1. Preserve and search edge logs for management paths (example: ingress logs in object storage)
zgrep -hE '"(GET|POST|HEAD) /actuator' ingress-logs/2026-*/*.gz \
  | awk '{print $1, $4, $7, $9, $10}' | sort | uniq -c | sort -rn | head -50
#   client IP, time, path, status, bytes sent
#   A 200 on /actuator/heapdump with hundreds of megabytes sent is a completed download.

# 2. Which endpoints are exposed right now? The index lists them.
curl -s https://api.example.com/actuator | jq -r '._links | keys[]'

# 3. Confirm without downloading the dump
curl -s -o /dev/null -w '%{http_code} %{size_download}\n' -r 0-0 https://api.example.com/actuator/heapdump

# 4. Did anyone use what they took? Look for use of the secrets, not just the download.
#    - database: logins from unknown addresses (pg_stat_activity now; connection logs historically)
#    - cloud: audit trail for the service's access key from addresses outside the cluster
#    - tokens: JWTs with valid signatures that the identity provider has no record of issuing
```

Record every finding in the incident timeline with timestamps. Identify the researcher's own requests so they can be separated from others.

### Fix

**Minutes: contain at the edge.** Route only what is public; do not rely on a deny rule for a path that has many spellings (`/actuator`, `/actuator;x`, `//actuator`, a custom base path).

```yaml
# ingress: allow-list the API prefix instead of routing "/"
spec:
  rules:
  - host: api.example.com
    http:
      paths:
      - path: /api
        pathType: Prefix
        backend: { service: { name: orders, port: { number: 80 } } }
```

**Hours: fix the service configuration and redeploy.**

```yaml
management:
  server:
    port: 9001                       # separate listener; not in the Service, not in the ingress
  endpoints:
    web:
      exposure:
        include: health,info,prometheus
  endpoint:
    health:
      show-details: never
      probes:
        enabled: true
        add-additional-paths: true   # /livez and /readyz on the main port for the kubelet (S02)
    env:
      show-values: never
    configprops:
      show-values: never
    heapdump:
      access: none                   # Boot 3.4+ access model (default from 3.5); older: enabled: false
```

```yaml
# only the monitoring namespace may reach the management port
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: orders-ingress, namespace: shop }
spec:
  podSelector: { matchLabels: { app: orders } }
  policyTypes: [Ingress]
  ingress:
  - ports: [{ port: 8080 }]
  - from:
    - namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: monitoring } }
    ports: [{ port: 9001 }]
```

```java
@Bean
@Order(1)
SecurityFilterChain managementSecurity(HttpSecurity http) throws Exception {
    http.securityMatcher(EndpointRequest.toAnyEndpoint())
        .authorizeHttpRequests(a -> a
            .requestMatchers(EndpointRequest.to(HealthEndpoint.class, InfoEndpoint.class)).permitAll()
            .anyRequest().hasRole("OPS"))                 // metrics scraper and operators authenticate
        .httpBasic(Customizer.withDefaults())
        .csrf(csrf -> csrf.disable());                    // no browser sessions on this chain
    return http.build();
}
```

Three independent layers (not routed, not reachable, not authorised) so that one mistake does not reproduce the incident.

**Days: rotate, in the order given in follow-up 2, and close the class of bug.** Put the configuration above into the platform starter and make the unsafe configuration fail to start in production:

```java
@AutoConfiguration
class ActuatorGuardAutoConfiguration {
    @Bean
    InitializingBean actuatorExposureGuard(WebEndpointProperties web, Environment env) {
        return () -> {
            Set<String> include = web.getExposure().getInclude();
            boolean risky = include.contains("*") || include.contains("heapdump") || include.contains("env");
            if (risky && env.acceptsProfiles(Profiles.of("prod"))) {
                throw new IllegalStateException(
                    "management.endpoints.web.exposure.include=" + include + " is not allowed in prod");
            }
        };
    }
}
```

When a heap dump is genuinely needed, take it out of band (`kubectl exec <pod> -- jcmd 1 GC.heap_dump /dumps/x.hprof` to an encrypted, access-controlled, auto-expiring volume) and treat the file as the most sensitive artefact the service produces. The same applies to dumps written by `-XX:+HeapDumpOnOutOfMemoryError`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Edge allow-list of public paths | Immediate containment, defence in depth | Every new public path needs a routing change | Always for internet-facing services |
| Separate management port | Management cannot be exposed by an application routing mistake | Probes on that port no longer prove the main listener works; second port to secure | Default; keep probe paths on the main port |
| Authentication on management endpoints | Protects against internal attackers (see S27) | Credentials for scrapers and operators to manage | Anything beyond `health` |
| Disable `heapdump` endpoint entirely | Removes the highest-value target | Diagnostics need `kubectl exec` access | Default everywhere |
| Fail-fast guard in the starter | Unsafe config cannot reach production | A blocked start during an emergency; needs a documented override | Fleets where copy-paste config is common |
| Short-lived, dynamic credentials | A stolen dump is worth minutes or hours | Dependency on the secret store at run time; rotation logic | Databases, cloud access, service-to-service |

### How the fix itself can fail

- **Rotation before containment.** New secrets are loaded into a process that is still dumpable. Guardrail: verify from outside that `/actuator/heapdump` returns 404 on every replica before rotating.
- **Rotation outage.** Replacing the signing key invalidates all sessions; replacing a database password in the wrong order locks the service out. Guardrail: dual-credential rotation (create new, deploy, verify, revoke old) for each dependency, and a communication plan for forced re-login.
- **The management port leaks another way.** A `Service` of type LoadBalancer, a wildcard port in a mesh gateway, or `hostNetwork`. Guardrail: network policy plus an external scan in CI/CD after deploy.
- **Probes break.** Moving management to 9001 without additional paths makes kubelet probes fail or, worse, pass while the main port is dead. Guardrail: `add-additional-paths` and a deploy smoke test.
- **The guard is bypassed by a different property.** `management.endpoints.web.base-path=/internal` or a custom `@Endpoint`. Guardrail: scan by behaviour (request the endpoints) in addition to scanning configuration.

### Follow-ups

**1.** Declare a security incident with an incident commander and a written timeline. Contain at the edge so the paths stop answering, and confirm from outside. Preserve evidence: export ingress, CDN and firewall logs for the whole retention period to immutable storage, and snapshot current configuration. Scope: which endpoints were exposed, since when (git history of the property), which requests reached them, from where, how many bytes were returned. Classify the data at risk by listing what this process holds in memory (secrets, tokens, categories of personal data). Bring in security, legal and privacy immediately, because regulatory notification deadlines (for example 72 hours under the General Data Protection Regulation) run from awareness, and that decision is theirs, not engineering's. Start the fleet scan in parallel, because the same copy-pasted property probably exists elsewhere. Thank the researcher and handle disclosure through the security team. Things not to do: download the dump over the public endpoint "to check", restart everything (it destroys in-memory evidence and does not remove the leak), or fix quietly.

**2.** Everything the process could read, ordered by what an attacker can do with it and by dependency. First, credentials that open other doors: cloud access keys or instance-role sessions, secret-store tokens, Kubernetes service-account tokens, config-server credentials. Rotating application secrets while the attacker can still read the secret store achieves nothing. Second, JWT signing keys: with the private key an attacker can mint a valid token for any user and role. Normal rotation overlaps old and new keys; here the old key is compromised, so it must be removed from the published key set as soon as the new one is active, accepting that every outstanding token becomes invalid (S23, S24). Third, database credentials: create a new login, roll the service onto it, revoke the old one, and review database audit logs for the exposure window. Fourth, third-party credentials: payment provider keys, OAuth client secrets, webhook signing secrets, messaging and cache passwords, TLS private keys if they were loaded from a keystore (reissue and revoke). Fifth, user-level material present in memory: revoke sessions and refresh tokens. Data-encryption keys need a specific decision: if a key that protects stored data was in the heap, rotation means re-encryption. Each rotation is verified (old credential demonstrably rejected) and logged.

**3.** Principle: the management plane is a different network surface from the application plane. Put it on `management.server.port`, do not include that port in the Service or ingress, restrict it with a network policy to the monitoring system and operators' access path, and optionally bind it to an internal interface. Expose the minimum (`health`, `info`, metrics); enable others temporarily and deliberately. Require authentication and a specific role for everything except health, using a dedicated `SecurityFilterChain` matched with `EndpointRequest.toAnyEndpoint()`. Keep `show-values` at `never` and health details hidden from anonymous callers. Disable `heapdump` and `shutdown`; never expose write operations (`loggers` POST) without authorisation and audit. Finally, route at the edge by allow-list so that a future endpoint under a new path is private by default.

**4.** Scan by behaviour and by configuration. Behaviour: take the inventory of public hostnames (DNS zones, ingress objects, load balancer listeners) and request `/actuator`, `/actuator/env`, `/actuator/heapdump` (with a range request) and common variants (`/manage`, `/management`, the service's configured base path, prefixed paths such as `/api/actuator`) from outside; do the same from inside the cluster against every pod IP and port to find services that are internal today but one routing change from public. Configuration: search all repositories and the config store for `exposure.include`, `management.security`, `endpoints.*.enabled`, and for security rules that `permitAll` on actuator paths. Platform: query the SBOM store for services with `spring-boot-actuator` and compare with the list that uses the platform starter. Then make it continuous: an external scan in the deploy pipeline, a policy check that rejects `include=*`, and the fail-fast guard.

**5.** Accept that any secret the application uses is in its heap while it is used; the goals are to make it short-lived, narrow and absent where possible. Use workload identity instead of static cloud keys (the platform issues short-lived credentials to the pod). Use dynamic database credentials from a secret store (unique per pod, with a lease of hours) or the cloud provider's token-based database authentication, with the pool's `maxLifetime` below the credential lifetime. Do not hold signing keys at all where avoidable: let the identity provider sign, and resource servers hold only public keys; where the service must sign, call a key management service or hardware module so the private key never enters the process. Deliver the remaining secrets as mounted files or through `spring.config.import` from a secret store rather than baking them into images or repositories, and support rotation without redeploy. Scope each credential to one service and least privilege so that one dump compromises one service. None of this removes the need to keep dumps private; it reduces what a dump is worth and for how long.

### What a weak answer misses

- It treats the report as a configuration bug and skips containment, evidence preservation, scoping and notification.
- It rotates "the database password" and forgets signing keys, cloud credentials, secret-store tokens and user sessions, or rotates before the leak is closed.
- It fixes one service and does not ask where else the same property was copied.
- It relies on one control (a deny rule or Spring Security) instead of layering routing, network and authorisation.
- It does not change how secrets are issued, so the next dump is just as damaging.

Related: S02 (probe paths when management moves ports), S04 (platform starter rules), S23 and S24 (key rotation and token revocation), S27 (internal network is not a trust boundary), S32 (where secrets live and how they rotate).

---

## S06 — Turning on virtual threads in Spring Boot

### The 60-second answer

`spring.threads.virtual.enabled=true` replaces thread pools with thread-per-task virtual threads in the places Boot auto-configures: Tomcat's request executor, the `applicationTaskExecutor` used by `@Async` and Spring MVC async processing, the task scheduler behind `@Scheduled`, and the listener container executors for Spring Kafka and RabbitMQ. It does not change your own executors, the common pool, client I/O threads or HikariCP. The important consequence is that every one of those pools was also a concurrency limit, and the limits are now gone: Tomcat's 200 threads used to cap in-flight requests in front of a 20-connection pool; now thousands of requests can queue for the same 20 connections and time out. The missing trace context comes from execution hand-offs (the new `SimpleAsyncTaskExecutor`, ad hoc virtual threads, the Kafka listener) that do not carry thread-bound context across. Before enabling it I would review four things: explicit limits in front of every scarce resource, pinning on JDK 21 (`synchronized` around blocking calls), context propagation across thread hand-offs, and library versions. I would enable it per service against readiness criteria, not fleet-wide by default.

### Mechanism from first principles

**What a pool was doing implicitly.** A platform thread pool gives you three things at once: reuse of expensive threads, a bound on concurrency, and a queue that provides back-pressure. Virtual threads make the first unnecessary and, in Boot's implementation (new thread per task), remove the other two.

```
Before (platform threads)                         After (virtual threads)

clients ──> Tomcat acceptor                       clients ──> Tomcat acceptor
              │ max-connections 8192                            │ max-connections 8192
              v                                                 v
        200 worker threads   <── concurrency cap          one virtual thread per request (no cap)
              │                                                 │
              v                                                 v
        Hikari pool: 20                                   Hikari pool: 20
        at most 180 waiters                               up to ~8,000 waiters
```

**The connection timeouts, with numbers.** Suppose a request holds a connection for 50 ms. The pool's capacity is 20 / 0.05 s = 400 requests per second. Before, with 200 threads, if arrivals exceeded 400 per second the 200 threads filled, further requests waited in Tomcat's connection queue, and at most 180 threads waited on Hikari, each for roughly 180 / 400 ≈ 0.45 s. After, nothing stops the server from starting work on every accepted connection. At 600 arrivals per second the backlog grows by 200 per second; after 60 s there are 12,000 queued demands (bounded in practice by `max-connections` and client timeouts), the wait at the back is 12,000 / 400 = 30 s, and Hikari's default `connectionTimeout` of 30 s starts firing: `SQLTransientConnectionException: HikariPool-1 - Connection is not available, request timed out after 30000ms`. The test showed better throughput because the test was not limited by the database.

**Pinning on JDK 21.** A virtual thread that blocks while inside a `synchronized` block or method cannot unmount; it holds its carrier (a platform thread of a small scheduler pool sized to the CPU count). If application or library code holds a monitor while waiting for a connection or doing I/O, a handful of such threads occupy every carrier, and the virtual threads that hold connections and want to return them cannot be scheduled. The result looks like pool exhaustion or a deadlock with idle CPU. JDK 24 (JEP 491) removes pinning for `synchronized`; the service here is on JDK 21. J01 treats this in depth.

**Thread-bound context.** `ThreadLocal` works on virtual threads; each virtual thread has its own. Within one request on one virtual thread, the security context, the transaction and the Mapped Diagnostic Context (MDC) behave exactly as before. Context is lost at a hand-off to another thread, and the property changes how hand-offs are made: the auto-configured executor is now a `SimpleAsyncTaskExecutor` built by a different builder, so customisations written against `ThreadPoolTaskExecutor` (a decorator set through a thread-pool customiser, a hand-built pool bean with an MDC-copying decorator that code no longer uses) do not apply; and developers start using `Thread.ofVirtual()` or `Executors.newVirtualThreadPerTaskExecutor()` freely, which carry nothing. Logback's MDC is not inheritable, so a child thread starts with an empty map.

### Diagnosis

```bash
# 1. Is the pool the queue? (Micrometer names; Prometheus replaces dots with underscores)
#    hikaricp.connections.pending   -> hundreds or thousands instead of < 20
#    hikaricp.connections.acquire   -> p99 approaching connection-timeout
#    hikaricp.connections.timeout   -> increasing
#    hikaricp.connections.usage     -> unchanged (the queries are not slower)

# 2. Where are the virtual threads? (platform dumps do not show them usefully)
jcmd 1 Thread.dump_to_file -format=json /tmp/threads.json
jq '[.threadDump.threadContainers[].threads[]
     | select(.stack | join(" ") | test("HikariPool.getConnection"))] | length' /tmp/threads.json
#   3187   <- requests parked waiting for a connection

# 3. Pinning (JDK 21-23): print a stack whenever a virtual thread blocks while pinned
java -Djdk.tracePinnedThreads=short -jar app.jar
#   Thread[#41,ForkJoinPool-1-worker-3,5,CarrierThreads]
#       com.example.PriceCache.get(PriceCache.java:57) <== monitors:1
#   or with JFR:
jcmd 1 JFR.start name=pin duration=120s filename=/tmp/pin.jfr
jfr print --events jdk.VirtualThreadPinned /tmp/pin.jfr | head -40

# 4. Lost context: log lines with an empty trace ID, grouped by logger and thread name
grep -E 'traceId=( |$|,)' app.log | awk '{print $4, $5}' | sort | uniq -c | sort -rn | head
#   the top entries name the classes that run after a hand-off (@Async methods, listener, scheduled jobs)
```

Also check that the process stays alive and scheduled tasks behave: with virtual threads, a fixed-rate task whose run time exceeds its period can overlap with itself, which shows as duplicate job executions.

### Fix

**Immediate mitigation.** Either turn the property off, or keep it and restore a bound in front of the database while failing fast:

```properties
spring.threads.virtual.enabled=true
spring.main.keep-alive=true                         # virtual threads are daemon threads
spring.datasource.hikari.maximum-pool-size=20
spring.datasource.hikari.connection-timeout=2000    # fail in 2 s, not 30 s
spring.task.execution.simple.concurrency-limit=100  # bound @Async fan-out (verify for your Boot version)
```

```java
/** Bounds concurrent database-using work; sheds load instead of queueing without limit. */
@Component
class DatabaseBulkhead {
    private final Semaphore permits = new Semaphore(40);          // 20 running + a short queue of 20

    <T> T call(Supplier<T> work) {
        boolean ok;
        try { ok = permits.tryAcquire(500, TimeUnit.MILLISECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new RejectedExecutionException(e); }
        if (!ok) throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "database busy");
        try { return work.get(); } finally { permits.release(); }
    }
}
```

A semaphore is the right primitive: it limits concurrency without pooling threads (J07). Place it around the transactional service call, not the whole request, so requests doing other I/O are not blocked by it. Add a global in-flight cap at the edge (ingress or a servlet filter with a semaphore) so memory is bounded.

**Context propagation.** Register one decorator; Boot applies a `TaskDecorator` bean to the auto-configured executor whether it is pooled or virtual:

```java
@Configuration(proxyBeanMethods = false)
class ContextPropagationConfig {
    @Bean
    TaskDecorator contextPropagatingTaskDecorator() {
        return new ContextPropagatingTaskDecorator();     // Spring Framework 6.1+, needs io.micrometer:context-propagation
    }

    @Bean
    DelegatingSecurityContextAsyncTaskExecutor securedAsyncExecutor(
            @Qualifier("applicationTaskExecutor") AsyncTaskExecutor delegate) {
        return new DelegatingSecurityContextAsyncTaskExecutor(delegate);   // use for @Async("securedAsyncExecutor")
    }
}
```

```properties
spring.kafka.listener.observation-enabled=true      # trace context from record headers into the listener
spring.kafka.template.observation-enabled=true
```

For ad hoc concurrency inside a request, wrap the executor instead of creating raw threads:

```java
// io.micrometer:context-propagation; verify the factory API for the version you use
ContextSnapshotFactory snapshots = ContextSnapshotFactory.builder().build();
ExecutorService exec = ContextExecutorService.wrap(
        Executors.newVirtualThreadPerTaskExecutor(), () -> snapshots.captureAll());
```

**Pinning.** On JDK 21, replace `synchronized` around blocking calls in your own code with `ReentrantLock`, upgrade libraries that pin, and add a test that fails on pinned events (run the integration suite with JFR and assert that no `jdk.VirtualThreadPinned` event exceeds a threshold). Or move to a JDK with JEP 491 and then re-measure (J04).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Virtual threads + explicit semaphores | High concurrency for blocking I/O with simple code | Limits must be designed per resource; new failure modes | I/O-bound services limited by thread count |
| Keep platform threads (property off) | Known behaviour, implicit limit | Threads cap concurrency for slow downstreams | CPU-bound services; services whose bottleneck is the database |
| Larger Hikari pool | Fewer waits | Moves the queue into the database; usually lowers throughput (S16) | Only if the database has measured headroom |
| Short `connection-timeout` + 503 | Fast failure, bounded memory | Visible errors under overload | Always, with client retries and backoff |
| JDK 24+ instead of code changes for pinning | Removes `synchronized` pinning | JDK upgrade; other pinning causes remain (native frames) | When an upgrade is already planned |
| Fleet-wide default | Uniformity | Unreviewed services lose their limits silently | Only after the platform starter supplies limits and propagation |

### How the fix itself can fail

- **Semaphore sized wrongly.** Too small throttles a healthy system; too large is no limit. Guardrail: size from pool size and measured hold time, expose permits in metrics, alert on rejections.
- **Limiter in the wrong place.** A semaphore held across a remote call plus a transaction reproduces S17. Guardrail: limit per resource, acquire late, release early.
- **`concurrency-limit` on `SimpleAsyncTaskExecutor` blocks the caller** when the limit is reached; a request thread calling an `@Async` method then waits. Guardrail: treat it as back-pressure deliberately or use a rejecting bulkhead.
- **Context propagation copies too much or leaks.** Propagating a security context into long-lived background work extends its lifetime. Guardrail: propagate tracing by default, security context only where the task acts for the user.
- **Scheduled tasks overlap** under the virtual-thread scheduler. Guardrail: make jobs re-entrant-safe or guard with a lock; prefer fixed-delay where overlap is not acceptable (verify the scheduler's semantics for your version).
- **Thread-local caches.** Libraries that cache buffers per thread now allocate per request (J03). Guardrail: watch allocation rate and GC after enabling.

### Follow-ups

**1.** Switched: Tomcat and Jetty request handling (one virtual thread per request; `server.tomcat.threads.max` no longer bounds anything); the auto-configured `applicationTaskExecutor`, which becomes a `SimpleAsyncTaskExecutor` creating a virtual thread per task and is used by `@Async`, Spring MVC asynchronous request processing and other integrations that ask for the application executor; the auto-configured task scheduler, which becomes a `SimpleAsyncTaskScheduler` for `@Scheduled`; and the listener container executors for Spring Kafka and RabbitMQ (the consumer's poll loop runs on a virtual thread). Not switched: any `Executor`, `ThreadPoolTaskExecutor` or `ExecutorService` bean you define yourself (and defining your own executor bean makes the auto-configured one back off); the ForkJoin common pool used by parallel streams and by `CompletableFuture` methods without an executor argument; HikariCP's housekeeping; Kafka producer and client network threads; Netty or Lettuce event loops; thread-pool bulkheads in Resilience4j. For the Kafka listener there is no extra concurrency: it is still one poll loop per container thread, bounded by partitions (S35).

**2.** By default, only Tomcat's `max-connections` (8,192) plus the accept backlog, which is far above what a 20-connection pool can serve. So the bound must be explicit: a semaphore or bulkhead around database work sized near the pool size plus a short queue; a short Hikari `connectionTimeout` so excess fails quickly; an in-flight request cap at the edge or in a filter; and per-downstream limits for HTTP clients, whose connection pools are now the only bound on outgoing calls. The design question for each scarce resource is "what is the limit, where does excess wait, for how long, and what does the caller see?", which used to be answered accidentally by the thread pool. J02 walks through the database case.

**3.** Inside one virtual thread nothing changes: `SecurityContextHolder` (thread-local strategy), `TransactionSynchronizationManager` (the bound connection and persistence context), MDC and the current tracing span are all thread-locals and work. Across a hand-off they do not travel by default. Transactions must not: an `@Async` method runs outside the caller's transaction and must open its own; passing managed entities across is the bug in S21. Security context travels only if you wrap the executor (`DelegatingSecurityContextAsyncTaskExecutor`) or set the inheritable strategy. Tracing and MDC travel if a context-propagating decorator captures the observation on submit and restores it on run; Micrometer Tracing then repopulates the MDC keys for trace and span ID when the scope opens, and custom MDC keys need their own accessor registered with the context-propagation library (verify the accessor available in your version). Two further points: thread names change (handlers are named differently and ad hoc virtual threads are unnamed), so log patterns and dashboards keyed on thread name lose information; and Scoped Values (J11) are the long-term replacement for thread-locals but Spring's own context holders still use thread-locals in these versions.

**4.** Anything that blocks while holding a monitor on JDK 21, and anything that assumes pooled threads. JDBC drivers: the PostgreSQL driver replaced `synchronized` with `ReentrantLock` in 42.6.0, and MySQL Connector/J did the same in the 9.x line (verify against release notes for the exact version). HTTP clients and connection pools (Apache HttpClient 5, OkHttp), caches (`ConcurrentHashMap.computeIfAbsent` with blocking loaders, older Caffeine loaders; J26), logging appenders that synchronise around I/O, and in-house libraries. Libraries with per-thread caches or `ThreadLocal` buffers (serialisers, some metrics code) for memory behaviour. Tracing and context libraries (Micrometer Tracing, context-propagation) at versions matching Boot 3.4's dependency management. Spring Kafka and Spring AMQP at the versions managed by Boot so that the property is honoured. And the JDK itself: 21 pins on `synchronized`; 24 and later do not; pinning inside native frames remains everywhere. The method is the same for all: run the load test with pinned-thread events recorded and fix or upgrade what shows up.

**5.** No. The property changes capacity behaviour, so it needs a per-service decision. Readiness criteria: the service is I/O-bound and thread-limited (worker threads saturated while CPU is low); explicit limits exist in front of every pool and downstream; a load test at 2× peak shows bounded queues and no pinned events above the threshold; context propagation is verified by a test that asserts trace IDs across `@Async`, scheduled and listener paths; memory and GC are within budget. Services that are CPU-bound (J05), bottlenecked on the database, or reactive already gain nothing. Rollout: put limits and propagation into the platform starter first so they are present by default, enable for a cohort of well-understood services, canary each with dashboards for pool pending, p99, rejections, pinned events and resident memory, and keep the property as a one-line rollback. Revisit the default after the fleet is on a JDK without `synchronized` pinning.

### What a weak answer misses

- It lists Tomcat and `@Async` and stops, missing the scheduler, the messaging listener containers and what is not switched.
- It does not see that the thread pool was the admission control for the connection pool, so it cannot explain the timeouts.
- It says "ThreadLocals do not work with virtual threads", which is wrong; the losses are at thread hand-offs.
- It ignores pinning on JDK 21 or claims JDK 24 makes review unnecessary.
- It proposes fleet-wide enablement without readiness criteria, cohorts or a rollback.

Related: J01 (pinning and carrier starvation), J02 (lost admission control), J03 (thread-local memory), J04 (JDK 24 monitor changes), J07 (semaphores versus pools), J11 (context and Scoped Values), S16 and S17 (pool sizing and hold time), S21 (`@Async` and the persistence context), S35 (listener concurrency).

---

## S07 — One endpoint, 1,201 queries

### The 60-second answer

Two different problems with the same root: an object graph was loaded without deciding how. The 1,201 statements are lazy loading driven by JSON serialisation: 1 query for the orders, 200 to initialise each order's `lines` collection, and 1,000 to initialise each line's `product` proxy. Each is fast; the cost is 1,201 network round trips. The attempted fix, a collection fetch join with `Pageable`, fails for a structural reason: a join to a collection returns one row per line, not one per order, so a SQL `LIMIT` would cut the result at a row boundary that has nothing to do with order boundaries. Hibernate therefore drops the limit from the SQL, reads the entire result and paginates in memory (`HHH000104`), which for a large customer means hydrating every order they ever placed. The options are: page over order IDs in SQL and then fetch the graph for just those IDs; batch fetching (`default_batch_fetch_size`), which turns N queries into N/batch; or, for a read endpoint, skip entities and select Data Transfer Object (DTO) projections in two queries. I would use projections or the two-step ID pattern here, make pagination-over-collection-fetch a hard error, and add query-count assertions so the regression cannot ship again.

### Mechanism from first principles

**Lazy loading.** A lazy to-many association is a `PersistentBag`/`PersistentSet` wrapper holding the owner's key and a reference to the session; a lazy to-one is a generated proxy subclass holding only the ID. The first time code touches either (a getter called by Jackson is enough), Hibernate issues a `SELECT` by key. The serialiser walks the graph one object at a time, so the loads happen one at a time.

```
GET /orders?customerId=42
  select ... from orders where customer_id = ? limit 200          1 query    200 orders
  for each order (Jackson calls getLines()):
      select ... from order_line where order_id = ?             200 queries  1,000 lines (5 per order)
      for each line (Jackson calls getProduct().getName()):
          select ... from product where id = ?                 1,000 queries (1,000 distinct products;
                                                                              a repeated product is served
                                                                              from the persistence context)
                                                               ─────────────
                                                                1,201 queries
```

2.8 s / 1,201 ≈ 2.3 ms per statement, which is the cost of a round trip plus parse and execute for a primary-key lookup. The database is not slow; the conversation is too chatty. Note that `@ManyToOne` and `@OneToOne` are `EAGER` by default in JPA, and with a JPQL query an eager to-one is loaded by an immediate secondary select per row, which is N+1 without anything touching the association. Map everything `LAZY` and decide fetching per use case.

**Why a collection fetch join breaks pagination.** SQL pages rows. The fetch join's rows are lines:

```
order_id | line_id | product          rows for "first 20 orders" = 100 rows, but the database does not
---------+---------+---------         know that. LIMIT 20 would return:
 1001    |  1      | A                  order 1001 (5 lines)
 1001    |  2      | B                  order 1002 (5 lines)
 1001    |  3      | C                  order 1003 (5 lines)
 ...                                    order 1004 (5 lines)   = 4 orders, not 20,
 1004    |  20     | T                  and an order split across the cut would be loaded with missing lines
```

Because a truncated collection would be silently wrong, Hibernate does not send `LIMIT/OFFSET` when the query fetches a collection. It executes the unbounded query, builds every root entity with its lines and products, and then returns elements `firstResult..firstResult+maxResults` from the in-memory list. That is the `HHH000104` warning. Memory is proportional to the whole filtered result, not to the page: a customer with 400,000 orders is 2,000,000 joined rows, each hydrated into entity state plus a dirty-checking snapshot (S09), which is gigabytes. The page count query makes it worse by running as well.

**Two collections.** Fetch-joining `lines` and, say, `payments` produces a Cartesian product per order: 5 lines × 3 payments = 15 rows for 8 real child rows; 50 × 50 = 2,500 rows for 100. With two `List` bags (no order column) Hibernate cannot tell duplicates created by the product from genuine duplicates, so it refuses with `MultipleBagFetchException`. Changing to `Set` silences the exception and keeps the product.

### Diagnosis

```properties
# local or test only
logging.level.org.hibernate.SQL=DEBUG
logging.level.org.hibernate.orm.jdbc.bind=TRACE
spring.jpa.properties.hibernate.generate_statistics=true
logging.level.org.hibernate.stat=DEBUG
```

What to look for:

```
-- repeated statement shape with different bind values, hundreds of times in one request
select p1_0.id, p1_0.name, p1_0.price from product p1_0 where p1_0.id=?

-- session metrics line at the end of the request (statistics enabled)
    81234000 nanoseconds spent preparing 1201 JDBC statements;
    2390112000 nanoseconds spent executing 1201 JDBC statements;

-- the in-memory pagination warning
HHH000104: firstResult/maxResults specified with collection fetch; applying in memory
```

In production, slow-query logs will not show N+1 because each statement is fast. Look instead at `pg_stat_statements` for statements with enormous `calls` and tiny `mean_exec_time`, at traces with hundreds of JDBC child spans under one request, and at a per-request statement-count metric if you have one. For the memory failure, the heap dump's dominator tree shows a `StatefulPersistenceContext` retaining hundreds of thousands of entities, and the SQL log shows the fetch-join query with no `limit` clause (or `fetch first`), which is the proof that pagination moved into memory.

### Fix

**Immediate mitigation** (one property, no code change): batch fetching. Hibernate then initialises up to 100 pending proxies or collections of the same type per query.

```properties
spring.jpa.properties.hibernate.default_batch_fetch_size=100
# make the dangerous query fail instead of warn
spring.jpa.properties.hibernate.query.fail_on_pagination_over_collection_fetch=true
```

Arithmetic: 1 (orders) + 200/100 = 2 (line collections) + 1,000/100 = 10 (products) = 13 queries instead of 1,201, with pagination still done in SQL on the root query.

**Durable option A: page IDs, then fetch the graph for those IDs.**

```java
public interface OrderRepository extends JpaRepository<Order, Long> {

    @Query(value = "select o.id from Order o where o.customerId = :cid",
           countQuery = "select count(o) from Order o where o.customerId = :cid")
    Page<Long> findIdsByCustomer(@Param("cid") long customerId, Pageable pageable);   // LIMIT in SQL

    @Query("""
           select o from Order o
           join fetch o.lines l
           join fetch l.product
           where o.id in :ids
           """)
    List<Order> findGraphByIds(@Param("ids") Collection<Long> ids);
}

@Transactional(readOnly = true)
public Page<OrderDto> list(long customerId, Pageable pageable) {
    Page<Long> ids = orders.findIdsByCustomer(customerId, pageable);
    Map<Long, Order> byId = orders.findGraphByIds(ids.getContent()).stream()
            .collect(Collectors.toMap(Order::getId, Function.identity()));
    return ids.map(id -> OrderDto.from(byId.get(id)));     // re-apply the page order; IN does not preserve it
}
```

Two data queries plus the count. Use `left join fetch` if orders without lines must appear.

**Durable option B (preferred for a read endpoint): DTO projections, no entities.**

```java
public record OrderRow(long id, Instant placedAt, String status) {}
public record LineRow(long orderId, long lineId, int quantity, BigDecimal unitPrice, long productId, String productName) {}

@Query("select new com.example.OrderRow(o.id, o.placedAt, o.status) from Order o where o.customerId = :cid")
Slice<OrderRow> findRows(@Param("cid") long customerId, Pageable pageable);

@Query("""
       select new com.example.LineRow(l.order.id, l.id, l.quantity, l.unitPrice, p.id, p.name)
       from OrderLine l join l.product p
       where l.order.id in :orderIds
       """)
List<LineRow> findLineRows(@Param("orderIds") Collection<Long> orderIds);
```

Group `LineRow`s by `orderId` in Java and assemble the response. Two queries, only the needed columns, no persistence-context cost, nothing left for the serialiser to trigger. `Slice` avoids the count query when the client only needs "is there a next page" (S15).

**Two collections.** Fetch one collection per query; the second query's results attach to the entities already in the persistence context:

```java
List<Order> page = orders.findGraphByIds(ids);          // lines + products
orders.fetchPaymentsByIds(ids);                         // "select o from Order o left join fetch o.payments where o.id in :ids"
```

or leave the second collection to batch fetching.

**Regression guard.**

```java
@SpringBootTest
@AutoConfigureMockMvc
class OrderListQueryCountTest {
    @Autowired MockMvc mvc;
    @Autowired EntityManagerFactory emf;

    @Test
    void listingOrdersUsesABoundedNumberOfStatements() throws Exception {
        // fixture: 30 orders x 4 lines x distinct products, so N+1 would be > 150 statements
        Statistics stats = emf.unwrap(SessionFactory.class).getStatistics();
        stats.setStatisticsEnabled(true);
        stats.clear();

        mvc.perform(get("/orders").param("customerId", "42").param("size", "20"))
           .andExpect(status().isOk());                 // through the real serialiser, where lazy loads happen

        assertThat(stats.getPrepareStatementCount()).isLessThanOrEqualTo(3);
    }
}
```

The test must go through serialisation and use fixtures with more than one parent and child, or it proves nothing. datasource-proxy (`ProxyDataSourceBuilder.create(ds).countQuery().build()` with `QueryCountHolder`) gives the same assertion at the JDBC level, independent of Hibernate.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fetch join / `@EntityGraph` (single query) | One round trip, entities fully loaded | Row multiplication; no SQL pagination with collections; one collection per query | Loading one aggregate or a small unpaged set you will modify |
| Two-step ID pattern | Correct SQL pagination plus one graph query | Two queries; ordering re-applied in memory; `IN` list size | Paged lists that need entities |
| Batch fetching (`@BatchSize`, global default) | N+1 becomes N/batch + 1 with no query changes | Still several queries; loads whole entities; hides sloppy access patterns | Safety net across the codebase; deep graphs |
| `@Fetch(SUBSELECT)` | One query per collection type | Re-runs the parent query as a subquery; interacts badly with paginated parents | Unpaged parent queries only |
| DTO projection | Fewest columns, no persistence context, immune to serialiser-triggered loads | More query and mapping code; not usable for updates | Read endpoints, lists, reports |

### How the fix itself can fail

- **Batch size hides the problem.** 13 queries today becomes 130 when page size or graph depth grows. Guardrail: the query-count test with a tight bound.
- **Huge `IN` lists.** Passing 10,000 IDs produces enormous statements and poor plans, and varying list sizes defeat statement caching. Guardrail: cap page size; `hibernate.query.in_clause_parameter_padding=true` to reduce distinct statement shapes.
- **Unstable paging.** If the ID query's `ORDER BY` is not unique, pages overlap or skip. Guardrail: always add the primary key as a tie-breaker (D02).
- **Cartesian product through a `Set`.** Replacing `List` with `Set` to silence `MultipleBagFetchException` returns correct data at quadratic cost. Guardrail: review rule and the fail-fast property; check row counts in tests.
- **`fail_on_pagination_over_collection_fetch` breaks an existing endpoint** that had been quietly paginating in memory. Guardrail: enable in tests first and fix what fails.
- **Projection drift.** A DTO constructor expression is checked at startup, but a renamed column in a native projection is not. Guardrail: repository tests against a real database.

### Follow-ups

**1.** One query loads 200 `Order` rows; `lines` on each is an uninitialised collection wrapper. When the JSON serialiser calls `getLines()` on the first order and iterates, Hibernate runs `select ... from order_line where order_id = ?`; that happens 200 times. Each loaded line holds a proxy for its product. When the serialiser reads a product property, Hibernate runs `select ... from product where id = ?`; with 1,000 lines referencing 1,000 distinct products that is 1,000 queries (a product referenced twice is loaded once, because the persistence context is keyed by entity ID). 1 + 200 + 1,000 = 1,201. Because open-session-in-view is on by default (S08), all of this happens during response rendering, outside any service-layer transaction, which is why nobody saw it in the service code.

**2.** Because the limit applies to result rows and a collection join makes the row count equal to the number of child rows. There is no `LIMIT` value that returns "20 orders with all their lines": lines per order vary, so the cut would fall mid-order and Hibernate would build an order with an incomplete collection, which is a silent correctness bug. Hibernate instead removes the limit from the SQL and applies `firstResult`/`maxResults` to the list of distinct root entities after reading everything, logging `HHH000104`. Time and memory therefore scale with the total matching data. A fetch join on a to-one association does not have this problem, because it does not multiply rows, and can be paginated in SQL safely.

**3.** *Fetch join*: one SQL statement with joins; the query author controls it; best for one aggregate or small result sets; multiplies rows and cannot paginate collections. *Entity graph* (`@EntityGraph(attributePaths = {"lines", "lines.product"})`): the same join-based loading declared separately from the query, so one derived query method can be reused with different graphs; identical limitations. *Batch fetching*: keeps associations lazy and, on first access, loads up to N pending ones of the same kind with `where id in (...)` (or an array parameter, depending on dialect and version); composes with pagination and with any number of collections; costs a few extra round trips and still loads full entities. *DTO projection*: selects exactly the columns the response needs into records; no proxies, no dirty-checking snapshots, no lazy loading at all; the cost is writing the queries and the assembly. My rule: commands that modify an aggregate load entities with an explicit fetch plan; queries that render lists use projections; batch fetching is a global safety net, not a design.

**4.** With two bags, `MultipleBagFetchException` at query creation, because the result is a Cartesian product whose duplicates cannot be distinguished from real ones. With sets or ordered lists, the query runs and returns `lines × payments` rows per order; Hibernate de-duplicates while hydrating, so the data is right and the cost is hidden: 50 × 50 children means 2,500 rows transferred and parsed to build 100 objects, and it grows multiplicatively with each further collection. The correct approach is one collection per query (the persistence context merges the results onto the same entity instances), or batch/subselect fetching for the second collection, or projections.

**5.** Make the query count part of the contract. Integration tests assert an upper bound on prepared statements per endpoint, with fixtures large enough to expose N+1 and with the request going through serialisation. Set `fail_on_pagination_over_collection_fetch=true` so the in-memory pagination case is an exception in tests. Disable open-session-in-view (S08) so that a lazy load during rendering fails loudly with `LazyInitializationException` instead of silently issuing queries. Return DTOs from the service layer, enforced by an architecture test, so the serialiser never sees an entity (S14). In production, emit statements-per-request as a metric or span attribute and alert on outliers; review `pg_stat_statements` for high-call primary-key lookups after each release.

### What a weak answer misses

- It says "use `JOIN FETCH`" without noticing that this is exactly what produced `HHH000104` and the out-of-memory failure.
- It cannot explain why the limit cannot be pushed to SQL (rows are lines, not orders).
- It fixes `MultipleBagFetchException` by switching to `Set` and creates a Cartesian product.
- It does not account for the 1,201 by source, or notice that serialisation, not service code, triggered the loads.
- It has no regression guard: no query-count test, no fail-fast setting, no production signal.

Related: S08 (open-session-in-view makes this invisible), S09 (persistence-context cost of large reads), S14 (entities in controllers), S15 (count queries and keyset pagination), D02 (deep pagination).

---

## S08 — The pool is exhausted and nobody is running a query

### The 60-second answer

The connections are checked out of the pool but doing nothing, because with open-session-in-view (OSIV) the Hibernate session lives for the whole HTTP request, and under Spring's default Hibernate configuration a session that has acquired a JDBC connection keeps it until the session closes. The endpoint loads an entity in the first few milliseconds, then spends 2–5 s in a remote pricing call and then renders JSON with lazy loads, holding the connection throughout. So the pool's capacity is 20 connections divided by a hold time of about 3.5 s, roughly 6 requests per second, for an endpoint whose real database work is about 20 ms and could support hundreds per second. The right boundary is: a connection is held only for the duration of a short transaction; nothing remote and no rendering happens inside it. Concretely: disable OSIV, have the service load exactly what the use case needs inside a short read-only transaction and return a DTO, call the pricing API with no connection held, and add pool-usage metrics and leak detection so any endpoint that holds a connection across a remote call is visible.

### Mechanism from first principles

**What OSIV does.** Boot registers an `OpenEntityManagerInViewInterceptor` for web applications when `spring.jpa.open-in-view` is true (the default; Boot logs a warning at startup saying that queries may run during view rendering). Before the handler runs it creates an `EntityManager` and binds it to the request thread; after the response is complete it closes it. Every repository call and every `@Transactional` method in that request reuses that one persistence context instead of creating its own.

**Why the connection stays out.** Hibernate decides when to acquire and release the physical connection through its connection handling mode. Spring's `HibernateJpaVendorAdapter` configures `DELAYED_ACQUISITION_AND_HOLD` for resource-local transactions unless you set a mode yourself: acquire on first need, release when the session closes. Without OSIV the session is opened and closed by the transaction manager around each transaction, so "session close" equals "transaction end". With OSIV the session closes at the end of the request, so:

```
request thread   |--load--|-------- pricing API 2-5 s --------|--render JSON (lazy loads)--|
EntityManager    |=========================== open (OSIV) ================================|
transaction      |-tx-|                                         (no transaction; autocommit)
JDBC connection       ^acquired .................. held, idle ................ used ......^released
database session |active|------------------ idle ---------------------|active (bursts)|
```

That matches the evidence exactly: Hikari counts the connection as active (checked out), while the database shows the session as `idle`, not `idle in transaction`, because the transaction has committed and the connection is merely being kept. (If the remote call were inside an `@Transactional` method, the database would show `idle in transaction`; that variant is S17.)

**Capacity.** Hold time ≈ 20 ms of queries + 2–5 s remote call + rendering ≈ 2.1–5.1 s, call it 3.5 s on average.

| Design | Hold time per request | Ceiling with 20 connections |
|---|---|---|
| Current (OSIV, hold across remote call) | 2.1–5.1 s | 20 / 5.1 ≈ 4 to 20 / 2.1 ≈ 9.5 requests/s |
| Connection only during queries | ≈ 0.02 s | 20 / 0.02 = 1,000 requests/s |

Above about 6 requests per second, arrivals exceed service rate, waiters queue for Hikari's `connectionTimeout` (30 s by default) and fail, and because the pool is shared, every other endpoint in the service times out too. More than 99% of the connection-time is spent idle.

### Diagnosis

```bash
# 1. Pool view (Micrometer): active = max, threads waiting, and long usage time
#    hikaricp.connections.active   20
#    hikaricp.connections.pending  35
#    hikaricp.connections.usage    p50 ~3.4 s, p99 ~5.2 s     <- hold time ~ request time is the signature
#    hikaricp.connections.acquire  p99 -> 30 s, hikaricp.connections.timeout increasing
```

```sql
-- 2. Database view: checked out but idle, last statement finished seconds ago
select pid, state, now() - state_change as idle_for, left(query, 60) as last_query
from pg_stat_activity
where application_name = 'orders' order by idle_for desc;
--  state | idle_for     | last_query
--  idle  | 00:00:03.9   | select o1_0.id, ... from orders o1_0 where o1_0.id=$1
```

```properties
# 3. Ask Hikari who is holding connections: logs the borrower's stack if held longer than the threshold
spring.datasource.hikari.leak-detection-threshold=2000
```

```
WARN  com.zaxxer.hikari.pool.ProxyLeakTask - Connection leak detection triggered for
      org.postgresql.jdbc.PgConnection@5b1d on thread http-nio-8080-exec-17, stack trace follows
  java.lang.Exception: Apparent connection leak detected
      at ...OrderRepository.findById(...)
      at ...OrderController.get(OrderController.java:41)      <- where it was borrowed
```

A thread dump taken at the same time shows those request threads blocked in the pricing client's socket read, and the remaining request threads in `HikariPool.getConnection`. Finally confirm the setting: the startup log contains the `spring.jpa.open-in-view is enabled by default` warning.

To find every statement that runs outside a transaction (the lazy loads during rendering) before changing anything, install a statement inspector temporarily:

```java
public class NonTransactionalSqlLogger implements StatementInspector {
    private static final Logger log = LoggerFactory.getLogger(NonTransactionalSqlLogger.class);
    @Override
    public String inspect(String sql) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            log.warn("SQL outside a transaction (will break with open-in-view=false): {}", sql, new Throwable());
        }
        return sql;
    }
}
// spring.jpa.properties.hibernate.session_factory.statement_inspector=com.example.NonTransactionalSqlLogger
```

### Fix

**Immediate mitigation** (while the code is being changed): put a tight timeout and a bulkhead on the pricing call so the hold time and the number of holders are bounded, and shorten the pool wait so other endpoints fail fast instead of hanging.

```properties
spring.datasource.hikari.connection-timeout=2000
pricing.client.connect-timeout=300ms
pricing.client.read-timeout=1500ms
```

If the endpoint allows it, call the pricing API before the first database access; that alone removes the remote call from the hold window.

**Durable fix: move the boundary.**

```properties
spring.jpa.open-in-view=false
# let Hibernate skip the autocommit check and delay connection acquisition to the first statement
spring.datasource.hikari.auto-commit=false
spring.jpa.properties.hibernate.connection.provider_disables_autocommit=true
```

```java
@Service
public class OrderQueryService {
    private final TransactionTemplate readTx;
    private final OrderRepository orders;
    private final PricingClient pricing;

    OrderQueryService(PlatformTransactionManager tm, OrderRepository orders, PricingClient pricing) {
        this.readTx = new TransactionTemplate(tm);
        this.readTx.setReadOnly(true);
        this.readTx.setTimeout(2);                       // seconds
        this.orders = orders;
        this.pricing = pricing;
    }

    public OrderView getOrder(long id) {
        // 1. short transaction: load everything the response needs, as a DTO. Connection held ~20 ms.
        OrderSnapshot snapshot = readTx.execute(status ->
                orders.findSnapshotById(id).orElseThrow(() -> new OrderNotFoundException(id)));

        // 2. remote call: no transaction, no session, no connection
        PriceQuote quote = pricing.quote(snapshot.productIds());

        // 3. pure in-memory assembly; the controller serialises a plain record
        return OrderView.of(snapshot, quote);
    }
}
```

`findSnapshotById` is a projection or a fetch-join query that loads the lines and product fields the view needs (S07). If the flow must write after the remote call (store the quoted price), do that in a second short transaction and protect it with a version check, because the data may have changed during the call (S13, S17).

**Rollout.** Turn OSIV off in the test profile first and run the web-layer tests; every `LazyInitializationException` is an endpoint that was querying during rendering. Use the statement inspector in production for a week to find the paths tests do not cover. Then disable per service behind a canary.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep OSIV | No `LazyInitializationException`; simple for server-rendered pages | Connection held for the request; queries during rendering; N+1 hidden | Small internal applications with no remote calls in requests |
| OSIV off + DTOs from the service | Connection held only in transactions; explicit fetch plans | Mapping code; initial wave of lazy-loading failures to fix | Any API service under load |
| Bigger pool | Postpones exhaustion | More idle database sessions; does not change the ceiling much (S16) | Temporary relief only |
| Reorder: remote call first | Removes the remote call from the hold window with little code | Not always possible (the call may need loaded data) | Quick win |
| `hibernate.enable_lazy_load_no_trans=true` | Makes exceptions disappear | A new session and connection per lazy load: N+1 plus N acquisitions | Never |
| Connection handling mode `DELAYED_ACQUISITION_AND_RELEASE_AFTER_TRANSACTION` | Releases after each transaction even with OSIV on | Spring cannot prepare the connection (read-only, isolation) the same way; lazy loads re-acquire repeatedly | Stopgap when OSIV cannot be removed yet; verify for your version |

### How the fix itself can fail

- **`LazyInitializationException` in production** on a path the tests missed. Guardrail: the statement-inspector survey before switching, canary rollout, and an alert on that exception.
- **Over-fetching as the "fix".** Developers add `EAGER` or `Hibernate.initialize` everywhere and re-create the N+1 inside the transaction. Guardrail: projections per use case and query-count tests (S07).
- **Stale data across the gap.** Data read in step 1 can change during the remote call. Guardrail: optimistic versioning on any later write; do not assume the snapshot is current.
- **Two short transactions instead of one** lose atomicity for read-modify-write flows. Guardrail: design the flow as explicit states (S17) rather than widening the transaction again.
- **Entities loaded by separate repository calls are now different instances** (no shared request-wide persistence context), which breaks code relying on identity. Guardrail: one transactional service method per use case.
- **Leak detection noise.** A 2 s threshold flags legitimate long transactions. Guardrail: tune it above the longest intended transaction and treat each report as a design question.

### Follow-ups

**1.** It binds one `EntityManager` to the request thread from before the controller runs until after the response is written, so lazy associations can be loaded anywhere in the request, including view templates and JSON serialisation. Outside `@Transactional` methods the session has no transaction, so those loads run in auto-commit mode and nothing is flushed. It is the default because Boot optimises for an application that works out of the box: without it, the first lazy access in a view throws `LazyInitializationException`, which is a confusing first experience, and the pattern was standard for server-rendered pages. The team kept the default for compatibility but added a startup warning so the choice is at least visible. The costs are the ones in this scenario: the persistence context and, once acquired, the connection live for the request; queries happen in the web layer where nobody reviews them; and database errors can occur after the service has "finished".

**2.** Without OSIV: `JpaTransactionManager` opens an `EntityManager` when a transaction begins and closes it when the transaction completes. The connection is acquired at begin (Hibernate must switch off auto-commit), or at the first statement if the pool disables auto-commit and `provider_disables_autocommit=true` tells Hibernate so; it is released at commit or rollback. Repository calls outside any transaction get their own short transaction from `SimpleJpaRepository`. With OSIV: the `EntityManager` already exists; the first transaction or statement acquires the connection, and with Spring's hold mode it is kept after the transaction commits, through whatever the controller does next, through rendering, until the interceptor closes the `EntityManager` at the end of the request. So the release point moves from "end of transaction" to "end of request".

**3.** Any code that touches an uninitialised lazy association or proxy outside a transaction: controllers that navigate entities, JSON serialisation of entities, view templates, mappers called in the web layer. It fails with `LazyInitializationException: could not initialize proxy - no Session`. Subtler changes: several repository calls in one controller no longer share a persistence context, so the same row loaded twice gives two instances and each call is its own transaction. The proper fix is to make the service method the unit of work: it is transactional, it loads what the use case needs with an explicit fetch plan (projection, fetch join, entity graph, batch fetching), maps to a DTO before returning, and the web layer never sees a managed entity. Improper fixes are `EAGER` mappings (they apply to every query, forever), `enable_lazy_load_no_trans` (one connection acquisition per lazy load), and re-enabling OSIV.

**4.** From the pool outward. Metrics: connection usage time per pool (`hikaricp.connections.usage`) compared with query time; a usage p50 in seconds when queries take milliseconds means connections are held across something else. Hikari's `leakDetectionThreshold` logs the stack trace of the borrower for any connection held longer than the threshold, which names the endpoint. Tracing: with JDBC instrumentation that records connection acquire and release as a span, look for traces where an outbound HTTP span lies inside a connection span. In code: an HTTP client interceptor that logs or counts whenever an outbound call is made while a transaction is active or while a session is bound and connected to the thread (the transaction check is in S17); and the statement inspector above for queries outside transactions. Statically: an architecture test that forbids remote-client types from being called from `@Transactional` methods catches the transactional variant.

**5.** Throughput ceiling = pool size / average connection hold time. With 20 connections and a hold of 2.1–5.1 s, between 4 and 9.5 requests per second for this endpoint, about 6 at a 3.5 s average, and that capacity is shared with every other endpoint using the pool, so in practice less. The ceiling is set entirely by the pricing API's latency, not by the database: if pricing slows to 8 s, capacity drops to 2.5 requests per second with no change in load. After the fix the hold time is the query time, about 20 ms, giving a pool-limited ceiling near 1,000 requests per second; the service is then limited by request threads and the pricing API's own capacity, which is where the limit should be, with its own timeout and bulkhead.

### What a weak answer misses

- It concludes "connection leak" or "increase the pool" instead of computing pool size divided by hold time.
- It does not explain why the database shows `idle` rather than `idle in transaction`, and so confuses this with a transaction wrapped around a remote call.
- It disables OSIV without a plan for finding and fixing rendering-time lazy loads, or fixes them with `EAGER` mappings.
- It does not know when the connection is acquired and released with and without OSIV.
- It leaves no detection in place for the next endpoint that holds a connection across a remote call.

Related: S07 (fetch plans and N+1), S14 (entities must not reach the web layer), S16 (pool sizing), S17 (transaction around a remote call), S06 (virtual threads remove the thread-pool limit in front of this pool), J02.

---

## S09 — A read-only export that takes twelve seconds and issues updates

### The 60-second answer

The export is paying for a unit-of-work machine it does not need. Loading 50,000 entities into a persistence context means that for each one Hibernate builds the entity, keeps a second copy of its loaded state for dirty checking, registers it in several maps, and at flush time compares every property of every entity against that copy. That is where the 10.5 s that is not SQL goes, along with garbage collection caused by 1.2 GB of short-lived objects. The unexpected `UPDATE`s are the dirty check finding real differences that nobody intended: something mutates entity state between load and flush (a getter that normalises, a converter that does not round-trip, a mapper that sorts or replaces a collection), so Hibernate faithfully writes the "change". `@Transactional(readOnly = true)` stops the flush and, with Spring and Hibernate, loads entities as read-only without snapshots, which removes the updates and roughly the snapshot memory, but it still materialises 50,000 managed entities. The right tool for a large read is not entities at all: a projection streamed from a database cursor with a fetch size, written to the response as it arrives, or for the largest exports the database's own bulk export (`COPY`), run with bounded concurrency.

### Mechanism from first principles

**What is held per managed entity.** For each row loaded as an entity, the persistence context keeps:

```
JDBC driver buffer   row bytes (whole result set, unless a cursor/fetch size is used)
entity instance      the object your code sees, plus its Strings, dates, embedded objects
loaded state         Object[] snapshot of every persistent property at load time (mutable values deep-copied)
EntityEntry          status, lock mode, version, reference to loaded state, persister
EntityKey + maps     entitiesByKey, entity-entry context, proxies, collection entries for each association
```

1.2 GB / 50,000 ≈ 24 KB per row. A row that is perhaps 1–2 KB on the wire becomes an order of magnitude more on the heap, and if the CSV is also built in memory before being returned there is a third copy. All of it is allocated in a burst, promoted or copied by the collector, and discarded at the end of the request.

**Flush.** A flush (at commit, or automatically before a query when flush mode is `AUTO`) walks every managed entity and, for each, compares current property values with the loaded-state array, property by property, using the type's equality. Cost is entities × properties: 50,000 × 30 properties = 1.5 million comparisons per flush, plus cascade processing and collection checks. One flush is tolerable. The expensive case is auto-flush: if the export loop runs any query (a lookup per chunk or, worse, per row), each query first flushes, and each flush re-checks everything loaded so far.

```
rows loaded so far:   10k      20k      30k      40k      50k
query in loop    ->  flush    flush    flush    flush    flush      (each checks ALL managed entities)
work per flush:       10k      20k      30k      40k      50k       -> total grows as n^2 / (2 x chunk)
```

With a lookup every 1,000 rows that is 50 flushes averaging 25,000 entities: 1.25 million entity checks, about 37 million property comparisons, to write a file.

**Why updates appear.** Dirty checking is a comparison of values, not a record of setter calls. Anything that makes the current value differ from the snapshot at flush time produces an `UPDATE` (of all columns unless `@DynamicUpdate` is used), bumps `@Version`, fires `@PreUpdate` and auditing listeners, and takes a row lock. Sources are listed under follow-up 2. "Occasionally" is the clue: only rows whose data hits the mutating path (a null to be defaulted, a string to be trimmed, a list not already sorted) are written.

### Diagnosis

```properties
spring.jpa.properties.hibernate.generate_statistics=true
logging.level.org.hibernate.stat=DEBUG
logging.level.org.hibernate.SQL=DEBUG
```

Session metrics at the end of the request show the split:

```
   1498213000 nanoseconds spent executing 1 JDBC statements;
   7310442000 nanoseconds spent executing 51 flushes (flushing a total of 1275000 entities and 0 collections);
```

`51 flushes` with a cumulative entity count far above 50,000 is the auto-flush pattern. Then:

```bash
# CPU: where is the time? (async-profiler or JFR execution samples)
#   DefaultFlushEntityEventListener.onFlushEntity -> AbstractEntityPersister.findDirty   = dirty checking
#   TypeHelper.deepCopy / EntityEntry creation                                           = hydration + snapshots
jcmd 1 JFR.start name=export duration=60s filename=/tmp/export.jfr settings=profile

# Memory: what is being allocated during one export?
jcmd 1 GC.class_histogram | head -20
#   [Ljava.lang.Object;  (loaded-state arrays)   EntityEntryContext$ManagedEntityImpl   EntityKey   byte[]
```

To find which property is "changing", log dirty properties at flush with an interceptor (remove after the investigation):

```java
public class DirtyPropertyLogger implements Interceptor {
    private static final Logger log = LoggerFactory.getLogger(DirtyPropertyLogger.class);

    @Override
    public boolean onFlushDirty(Object entity, Object id, Object[] current, Object[] previous,
                                String[] names, Type[] types) {
        for (int i = 0; i < names.length; i++) {
            if (previous != null && !Objects.equals(current[i], previous[i])) {
                log.warn("{}#{} dirty: {} [{}] -> [{}]", entity.getClass().getSimpleName(), id,
                         names[i], previous[i], current[i], new Throwable("flush origin"));
            }
        }
        return false;       // do not modify state
    }
}
// spring.jpa.properties.hibernate.session_factory.interceptor=com.example.DirtyPropertyLogger
```

The log names the property and both values, which usually identifies the cause immediately (`"  ACME "` versus `"ACME"`, `null` versus `ACTIVE`, the same list in a different order). On the database side, `pg_stat_statements` shows `UPDATE` calls attributed to the export's application name, and the audit column `updated_at` changes on rows nobody edited.

### Fix

**Immediate mitigation:** make the transaction read-only. No flush, no updates, smaller footprint.

```java
@Transactional(readOnly = true)
public void export(Writer out) { ... }
```

and fix the mutation at its source (follow-up 2) so the entity is not a trap for the next caller.

**Durable: stream projections from a cursor.**

```java
public record AccountCsvRow(long id, String email, String status, Instant createdAt) {}

public interface AccountExportRepository extends Repository<Account, Long> {
    @QueryHints(@QueryHint(name = "org.hibernate.fetchSize", value = "1000"))
    @Query("""
           select new com.example.AccountCsvRow(a.id, a.email, a.status, a.createdAt)
           from Account a where a.tenantId = :tenantId order by a.id
           """)
    Stream<AccountCsvRow> streamRows(@Param("tenantId") long tenantId);
}
```

```java
@RestController
class ExportController {
    private final AccountExportRepository repo;
    private final TransactionTemplate readTx;
    private final Semaphore exports = new Semaphore(2);        // exports hold a connection for their whole duration

    ExportController(AccountExportRepository repo, PlatformTransactionManager tm) {
        this.repo = repo;
        this.readTx = new TransactionTemplate(tm);
        this.readTx.setReadOnly(true);
        this.readTx.setTimeout(120);
    }

    @GetMapping(value = "/accounts/export", produces = "text/csv")
    ResponseEntity<StreamingResponseBody> export(@RequestParam long tenantId) {
        if (!exports.tryAcquire()) {
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).header(HttpHeaders.RETRY_AFTER, "30").build();
        }
        StreamingResponseBody body = out -> {
            try {
                readTx.executeWithoutResult(status -> {       // the cursor needs an open transaction
                    try (Stream<AccountCsvRow> rows = repo.streamRows(tenantId);
                         Writer w = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))) {
                        w.write("id,email,status,created_at\n");
                        for (Iterator<AccountCsvRow> it = rows.iterator(); it.hasNext(); ) {
                            w.write(Csv.line(it.next()));     // escaping, including formula characters
                        }
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);    // client went away: roll back and stop
                    }
                });
            } finally {
                exports.release();
            }
        };
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=accounts.csv")
                .body(body);
    }
}
```

Memory is now about one fetch batch (1,000 rows) regardless of result size, there is no persistence context, and nothing can be flushed.

**If entities must be streamed** (logic lives on them), keep the context from growing:

```java
try (Stream<Account> s = repo.streamEntities(tenantId)) {      // inside a read-only transaction, with fetch size
    s.forEach(a -> { write(a); entityManager.detach(a); });
}
```

**Largest exports: let the database produce the file.**

```java
jdbcTemplate.execute((ConnectionCallback<Long>) con ->
    con.unwrap(PGConnection.class).getCopyAPI().copyOut(
        "COPY (SELECT id, email, status, created_at FROM account WHERE tenant_id = " + tenantId +   // long, not user text
        " ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)", out));
```

`COPY` cannot take bind parameters, so only validated numeric values may be concatenated. For exports that take minutes, do not tie them to an HTTP request at all: run them as a job that writes to object storage and return a link (S38), ideally reading from a replica.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `readOnly = true` on entity loading | No flush, no accidental updates, less memory | Still builds all entities; result still fully in memory | Small and medium reads that need entity logic |
| DTO projection (list) | No persistence context, fewer columns | Whole result in memory | Up to tens of thousands of small rows |
| Projection + cursor streaming | Constant memory | Transaction and connection held for the whole download; slow clients hold them longer | Large synchronous exports with a concurrency cap |
| `StatelessSession` | Entity mapping without a persistence context | No lazy collections, cascades or first-level cache; different API | Batch reads and writes that want entity classes |
| Plain JDBC / `COPY` | Fastest, least memory | No ORM mapping; SQL maintained by hand; database-specific | Very large exports, fixed formats |
| Asynchronous job to object storage | No long request; retryable; off the primary | More moving parts; delivery and expiry to design | Anything over about a minute or 100 MB |

### How the fix itself can fail

- **The driver still buffers everything.** With PostgreSQL the fetch size is ignored unless auto-commit is off (a transaction is open) and the result set is forward-only; the symptom is unchanged memory. Guardrail: verify with a heap histogram or by watching rows arrive incrementally; keep the transaction around the stream.
- **A slow client pins a connection and a snapshot.** The transaction stays open while the client downloads, holding back vacuum on the primary (D12, D39). Guardrail: transaction timeout, concurrency semaphore, a dedicated small pool or a replica, or the asynchronous design.
- **Stream not closed.** A repository `Stream` that is not closed leaks the cursor and connection. Guardrail: always try-with-resources; leak detection on the pool.
- **Streaming on an error path.** Once bytes are sent the status code cannot change; a failure mid-stream produces a truncated file that looks valid. Guardrail: write a trailer row or checksum, or use the job design where failure is a state.
- **`readOnly` hides the mutation bug.** The mutating getter still corrupts state for any read-write caller. Guardrail: fix the source and add a test asserting zero updates after a load-and-flush.
- **Read-only entities silently ignore intended changes** if someone later adds a write to the same method. Guardrail: keep export code separate from command code.

### Follow-ups

**1.** For each entity in the persistence context, the flush listener obtains the current property values from the instance and compares them with the loaded-state snapshot taken at load time, property by property with the mapped type's equality (or asks the entity itself if bytecode enhancement provides dirty tracking). If any differ, it schedules an update action with the dirty properties, increments the version if there is one, and invokes interceptors and `@PreUpdate` callbacks. It also cascades the flush to associations and examines every collection wrapper to see whether it was dereferenced, replaced or modified, scheduling collection removes, recreates or row updates. Then the action queue executes inserts, updates, collection operations and deletes in order. So the cost is proportional to everything that is managed, not to what changed, which is why a large read inside a flushing context is expensive.

**2.** Differences between the current value and the snapshot that are not business changes. Common sources: a getter or setter with logic under property access (trimming, upper-casing, defaulting null to a value, returning a new collection); an `AttributeConverter` that does not round-trip (`convertToEntityAttribute(convertToDatabaseColumn(x))` is not equal to `x`, for example JSON whose key order or number format changes) or whose attribute type lacks a proper `equals`; mapping or export code that mutates the entity (sorting a list in place, replacing a collection with a new instance, which makes Hibernate delete and re-insert the rows); `@PostLoad` callbacks that set persistent fields; normalisation of temporal or numeric values (precision, time zone, scale); an embeddable whose columns are all null being replaced by an empty instance. The update then cascades into `@Version` increments, modified-date auditing and optimistic-lock failures for real writers. Find the property with the interceptor above, fix the source, and prefer field access plus immutable value types so reads cannot change state.

**3.** In Spring with Hibernate it does four things. It sets the session's flush mode to `MANUAL`, so there is no flush at commit and no auto-flush before queries: no dirty checking and no updates unless code calls `flush()` explicitly. It marks the session default read-only (Spring 5.1 and later), so entities loaded in that transaction are read-only: Hibernate does not keep the loaded-state snapshot for them and skips them in dirty checking, which saves memory and time (verify the exact behaviour for your Hibernate version). It calls `setReadOnly(true)` on the JDBC connection, which the driver may turn into a read-only transaction that the database enforces. And it exposes the flag to infrastructure such as a routing data source (S20). What it does not do: avoid hydrating full entities, avoid the persistence-context bookkeeping per entity, stream the result, or reduce the query count. It is a correct default for query methods, not a tool for bulk reads.

**4.** Choose by size and by what the code needs. *Projections* (records via constructor expressions, interfaces, or tuples) for anything that only reads columns: no managed state, fewer bytes, immune to lazy loading. *Streaming* (a `Stream` or scrollable result with a fetch size, inside a transaction) when the result does not fit comfortably in memory: process row by row; if entities are streamed, detach or clear periodically, because streaming alone does not stop the persistence context from accumulating them. *`StatelessSession`* when you want entity classes without a persistence context: no first-level cache, no dirty checking, no cascades, no transparent lazy loading of collections; every operation goes straight to SQL. *Plain JDBC* (`JdbcTemplate` with a `RowCallbackHandler` and fetch size) or the database's export command when volume is high and the mapping is trivial. For 50,000 rows to CSV, a streamed projection is enough; for millions, `COPY` or an asynchronous job.

**5.** The database must hand rows over incrementally and the driver must not buffer them. PostgreSQL JDBC reads the entire result into memory by default; it uses a server-side cursor (a named portal, fetched in batches) only when auto-commit is off, the statement is forward-only, and the fetch size is greater than zero. So: open a transaction, set the fetch size (query hint `org.hibernate.fetchSize`, `Statement.setFetchSize`, or `JdbcTemplate.setFetchSize`), consume the stream inside the transaction, and close it. MySQL Connector/J streams row by row when the fetch size is `Integer.MIN_VALUE` on a forward-only, read-only statement (the connection can do nothing else until the result is consumed), or uses a server-side cursor with `useCursorFetch=true` and a positive fetch size. On the HTTP side, write to the response as rows arrive (`StreamingResponseBody`), not to a `String` or `byte[]`. Choose the fetch size as a trade between round trips and memory: 1,000 rows of 1 KB is 1 MB per batch and 50 round trips for 50,000 rows. And decide deliberately what a long-lived cursor on the primary costs; often the answer is to read from a replica or snapshot.

### What a weak answer misses

- It adds `readOnly = true` and declares victory, leaving 50,000 hydrated entities and the whole result in memory.
- It cannot say what flush does per entity or why auto-flush before queries makes the cost quadratic.
- It treats the unexpected updates as a Hibernate bug rather than finding the code that mutates state on read.
- It sets a fetch size without knowing the driver ignores it outside a transaction (PostgreSQL) or needs a special value (MySQL).
- It ignores that a streamed export holds a connection and a transaction for as long as the client takes to download.

Related: S07 (projections and query counts), S08 (connection hold time), S10 (the write-side mirror: persistence-context growth), S15 (streaming and pagination at scale), S22 (long transactions), S38 (exports as asynchronous jobs), D12 and D39 (long transactions and vacuum).

---

## S10 — `saveAll` of 100,000 rows takes four minutes

### The 60-second answer

Batching is configured but cannot happen, because `GenerationType.IDENTITY` means the database assigns the primary key during the `INSERT`, and Hibernate needs the key the moment an entity becomes managed. So every `persist` executes its own `INSERT` immediately and reads back the generated key: 100,000 statements, 100,000 round trips, about 2.4 ms each, which is the four minutes. `hibernate.jdbc.batch_size=50` only groups statements that Hibernate is able to defer to flush time, and identity inserts are not deferrable. The slowdown and memory growth are the persistence context: all 100,000 entities stay managed with their snapshots until the transaction ends, every flush re-examines all of them, and the heap fills. The fix: generate IDs before the insert (a sequence with `allocationSize` and the pooled optimiser, so one sequence call covers 50 IDs), set `batch_size`, `order_inserts` and `order_updates`, enable the driver's multi-row rewrite (`reWriteBatchedInserts=true` on PostgreSQL), and process in chunks with `flush()` and `clear()` in separate transactions. For real volume I would bypass JPA and use JDBC batches or `COPY`.

### Mechanism from first principles

**Why the ID is needed at `persist`.** The persistence context is a map keyed by entity type and ID. `persist(entity)` must return with the entity managed, which means it must have its identifier. There are two ways to get one:

```
IDENTITY                                           SEQUENCE (allocationSize = 50, pooled optimiser)

persist(e1) -> INSERT ... RETURNING id   (trip 1)   persist(e1)  -> select nextval('seq')   (trip 1, covers 50 ids)
persist(e2) -> INSERT ... RETURNING id   (trip 2)   persist(e2)  -> id from memory
...                                                 ...
persist(e50)-> INSERT ... RETURNING id   (trip 50)  persist(e50) -> id from memory
                                                    flush        -> 1 JDBC batch of 50 INSERTs (trip 2)

50 rows = 50 round trips                            50 rows = 2 round trips
100,000 rows = 100,000 round trips                  100,000 rows = 2,000 + 2,000 = 4,000 round trips
```

With identity, the insert *is* the ID generation, so it cannot wait for flush and cannot be grouped with its neighbours; Hibernate disables JDBC insert batching for such entities. `saveAll` does not help: it is a loop over `save` inside one transaction, and `save` calls `persist` for new entities.

**The arithmetic.** 240 s / 100,000 = 2.4 ms per row, which is a network round trip plus per-statement overhead, not disk speed. Moving to 4,000 round trips at a few milliseconds each (a batch of 50 takes longer than one insert, but far less than 50) brings the run to the order of 10–20 s; multi-row rewrite and chunked commits improve it further. These are estimates to be confirmed by measurement, but the ratio of round trips (25×) is exact.

**Why it gets slower as it goes.** Everything persisted stays in the persistence context until the transaction ends: entity, loaded-state snapshot, entry and map nodes (S09). Two effects compound. First, memory: 100,000 entities with snapshots can be hundreds of megabytes; as the heap fills, garbage collection runs more often and for longer, taking a growing share of CPU, and the last part of the run is spent mostly collecting. Second, flush cost: any flush (the final one at commit, and every auto-flush triggered by a query inside the loop, such as a duplicate check or a lookup) dirty-checks all managed entities, so a per-row lookup turns the job into quadratic work: by row 90,000 each query first examines 90,000 entities.

```
time per 1,000 rows
  ^                                             . .
  |                                        .  .
  |                               .  .  .
  |  .  .  .  .  .  .  .  .  .
  +-----------------------------------------------> rows persisted
     constant insert cost        + growing flush / GC cost of a context that is never cleared
```

**A related trap.** If the entity has an application-assigned ID and no `@Version`, Spring Data's `save` cannot tell it is new, calls `merge`, and Hibernate issues a `SELECT` before each `INSERT`, doubling the round trips. Implement `Persistable.isNew()` or call `persist` directly.

### Diagnosis

```properties
spring.jpa.properties.hibernate.generate_statistics=true
logging.level.org.hibernate.stat=DEBUG
logging.level.org.hibernate.SQL=DEBUG
```

```
-- session metrics: statements but no batches
   212000000000 nanoseconds spent executing 100000 JDBC statements;
              0 nanoseconds spent executing 0 JDBC batches;
   ... spent executing 1 flushes (flushing a total of 100000 entities and 0 collections);
```

After the fix the same line should read roughly `2000 JDBC statements` (sequence calls) and `2000 JDBC batches`. Cross-check outside Hibernate:

```sql
-- database: how many times was the insert executed, and in what shape?
select calls, rows, left(query, 80) from pg_stat_statements where query ilike 'insert into txn%';
--  calls=100000 rows=100000  insert into txn (amount, ...) values ($1, ...)            <- one row per call
--  after rewrite: far fewer calls, statements with many VALUES tuples
```

```bash
# JVM: is the tail slow because of GC and a huge persistence context?
jstat -gcutil 1 5s        # old generation climbing towards 100%, GC time fraction rising through the run
jcmd 1 GC.class_histogram | head   # the entity class, Object[] snapshots, EntityEntry instances ~100,000 each
```

A JDBC proxy such as datasource-proxy logs each execution with `Batch:True/False` and `BatchSize`, which is the most direct proof of what reached the driver. Check also for queries inside the loop in the SQL log: a `select` between inserts is the auto-flush trigger.

### Fix

**Immediate mitigation (no schema change):** chunk the work and clear the context, which fixes memory and the slowdown even though inserts are still single statements.

**Durable: sequence IDs, batching, chunked transactions.**

```sql
-- PostgreSQL: a sequence whose increment matches allocationSize
CREATE SEQUENCE txn_id_seq INCREMENT BY 50 START WITH 1;
-- existing table with identity/serial: start above the current maximum, then drop the identity default
SELECT setval('txn_id_seq', (SELECT coalesce(max(id), 0) + 50 FROM txn));
ALTER TABLE txn ALTER COLUMN id DROP IDENTITY IF EXISTS;
```

```java
@Entity
@Table(name = "txn")
public class Txn {
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "txn_seq")
    @SequenceGenerator(name = "txn_seq", sequenceName = "txn_id_seq", allocationSize = 50)
    private Long id;
    // ...
}
```

```properties
spring.jpa.properties.hibernate.jdbc.batch_size=50
spring.jpa.properties.hibernate.order_inserts=true
spring.jpa.properties.hibernate.order_updates=true
# pgJDBC: turn a batch of single-row INSERTs into multi-row INSERT ... VALUES (...),(...)
spring.datasource.url=jdbc:postgresql://db:5432/app?reWriteBatchedInserts=true
```

```java
@Service
public class TxnImporter {
    private static final int BATCH = 50;          // = hibernate.jdbc.batch_size = allocationSize
    private static final int CHUNK = 5_000;       // rows per transaction

    private final TransactionTemplate tx;
    @PersistenceContext private EntityManager em;

    TxnImporter(PlatformTransactionManager tm) { this.tx = new TransactionTemplate(tm); }

    public void importAll(List<TxnRecord> records) {
        for (int from = 0; from < records.size(); from += CHUNK) {
            List<TxnRecord> chunk = records.subList(from, Math.min(from + CHUNK, records.size()));
            tx.executeWithoutResult(status -> {
                int i = 0;
                for (TxnRecord r : chunk) {
                    em.persist(Txn.from(r));
                    if (++i % BATCH == 0) {       // send the batch, then drop the managed entities
                        em.flush();
                        em.clear();
                    }
                }
                em.flush();
                em.clear();
            });                                   // commit per chunk: bounded memory, bounded locks, restartable
        }
    }
}
```

Chunked commits mean a failure at 95% no longer rolls everything back, so the import must be restartable: record the last committed chunk (or give rows a natural unique key) so a rerun skips or upserts what is already there (S22).

**Volume path: skip the persistence context entirely.**

```java
jdbcTemplate.batchUpdate(
    "insert into txn (id, account_id, amount, booked_at) values (nextval('txn_bulk_seq'), ?, ?, ?)",
    records, 1_000,
    (ps, r) -> { ps.setLong(1, r.accountId()); ps.setBigDecimal(2, r.amount()); ps.setObject(3, r.bookedAt()); });

// or PostgreSQL COPY: typically the fastest path into a table
long rows = jdbcTemplate.execute((ConnectionCallback<Long>) con ->
    con.unwrap(PGConnection.class).getCopyAPI().copyIn(
        "COPY txn_staging (account_id, amount, booked_at) FROM STDIN WITH (FORMAT csv)", csvReader));
```

Load into a staging table with `COPY`, validate, then `INSERT ... SELECT ... ON CONFLICT DO NOTHING` into the real table in bounded transactions. D38 covers the database side (indexes, write-ahead log, constraints) of going faster still.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep `IDENTITY`, add flush/clear chunks | Fixes memory and slowdown with no schema change | Still one round trip per row | Small imports; MySQL without an alternative ID strategy |
| `SEQUENCE` + pooled optimiser + batching | 25× fewer round trips, entities and callbacks preserved | Schema change; gaps in IDs; increment must match `allocationSize` everywhere | Default for PostgreSQL/Oracle entities that are bulk-inserted |
| Larger `allocationSize` / batch size | Fewer sequence calls and round trips | Larger ID gaps on restart; bigger statements and lock footprints; diminishing returns past ~50–100 | Heavy insert workloads, after measuring |
| Application-generated IDs (time-ordered UUID, Snowflake-style) | No database call for IDs; works on any database | Wider keys; `isNew` detection needs `Persistable` or `@Version` | MySQL, sharded systems (D04, D25) |
| Driver rewrite to multi-row inserts | Fewer statements executed server-side | Per-row update counts unavailable; very large statements if batch is huge | PostgreSQL and MySQL batch inserts |
| JDBC batch / `COPY` | Order-of-magnitude faster, constant memory | No entity callbacks, auditing, validation, cascades or cache maintenance | Hundreds of thousands of rows and up |

### How the fix itself can fail

- **Sequence increment and `allocationSize` disagree.** If the database increments by 1 while Hibernate assumes 50, ID ranges overlap and inserts fail with duplicate keys (or Hibernate rejects the mismatch at startup, depending on version and settings). Guardrail: migration and mapping changed together; schema validation in CI.
- **Another writer uses the sequence differently.** A SQL script calling `nextval` and treating the value as a single ID collides with Hibernate's pooled range. Guardrail: document the convention; give bulk loaders their own sequence or ID range.
- **Batching silently off again.** Interleaved entity types without `order_inserts`, `@DynamicInsert`/`@DynamicUpdate` producing differing SQL, or a later switch back to identity. Guardrail: a test asserting the number of prepared statements or batches for a 1,000-row import.
- **`clear()` detaches things still in use.** Entities referenced after the clear are detached; lazy access fails and later changes are not saved. Guardrail: keep the import loop self-contained; pass IDs, not entities, across chunk boundaries.
- **Partial import.** Chunked commits leave half the file loaded when the job dies. Guardrail: checkpointing plus idempotent inserts (unique natural key with upsert), and a reconciliation count at the end.
- **Bypassing JPA skips side effects.** Auditing columns, outbox events, validation and second-level cache entries are not produced. Guardrail: list what the entity lifecycle did and reproduce what matters in SQL (defaults, triggers, explicit event rows).
- **Load on the primary.** A faster import generates write-ahead log faster and can lag replicas. Guardrail: throttle on replication lag (S22, D16).

### Follow-ups

**1.** With identity generation the key does not exist until the row is inserted, and Hibernate must know the key as soon as `persist` returns: the persistence context is keyed by it, associations to the new entity need it as a foreign key value, and `equals`/collections may depend on it. So the insert is executed immediately at `persist`, outside the normal action queue that flush would otherwise order and batch, and the generated key is read back from that single statement. Batching would require deferring the inserts and then matching generated keys returned from a JDBC batch to entities, which Hibernate does not do for identity columns; it turns insert batching off for those entities regardless of `batch_size`. Updates and deletes of such entities can still be batched; only inserts are affected.

**2.** IDs come from a sequence call that is separate from the insert, so Hibernate can assign the ID in memory and defer the insert to flush, where it can be batched. With `allocationSize = 50` and the pooled optimiser, the database sequence increments by 50 and each `nextval` reserves a block of 50 IDs for that JVM; the following 49 `persist` calls take IDs from memory with no database call. For 100,000 rows that is 2,000 sequence calls instead of 100,000. Trade-offs: IDs are not gap-free (the unused part of a block is lost on restart, up to 49 per node per restart) and not globally ordered by insertion time across nodes; the database increment and the mapping must agree; and anything else that reads the sequence must understand the block convention. Larger allocation sizes reduce calls further with larger gaps; beyond the batch size the benefit is small.

**3.** JDBC batching groups consecutive statements that have identical SQL. If a flush contains inserts for parents and children interleaved (parent, child, child, parent, child, ...), every change of table ends the current batch, and batches degrade to size one or two. `hibernate.order_inserts=true` sorts the pending inserts by entity type (keeping parents before children so foreign keys are satisfied) so each table's rows are contiguous and form full batches. `hibernate.order_updates=true` sorts updates by entity type and primary key: it enables full batches in the same way and also makes transactions acquire row locks in a consistent order, which reduces deadlocks between concurrent batch writers (D11). The cost is a sort per flush, which is negligible next to the round trips saved. Note that dynamic SQL generation (`@DynamicUpdate`) produces different statements per row and defeats update batching.

**4.** Every persisted entity stays managed: the context holds the instance, a snapshot of its state and bookkeeping entries, and each flush walks all of them to look for changes. Over a long import that means memory grows linearly and flush cost grows with the number of entities already inserted; with any query in the loop, auto-flush makes total work quadratic, and as the heap fills the collector consumes more and more time. The pattern: process in fixed-size batches, and after each batch call `flush()` (send the batch to the database) and `clear()` (detach everything, releasing memory); align the batch with `hibernate.jdbc.batch_size`; commit every few thousand rows so transactions, locks and undo stay bounded and the job can restart from a checkpoint. Avoid queries inside the loop (pre-load lookups into a map, or rely on a unique constraint for duplicates), or set the flush mode to commit for the import. A `StatelessSession` achieves the same by having no persistence context at all.

**5.** When the entity lifecycle adds no value and volume makes its cost visible: initial loads, nightly imports of hundreds of thousands or millions of rows, backfills, and migrations. Use `JdbcTemplate.batchUpdate` with the driver rewrite for moderately large sets, and the database's bulk loader (`COPY` in PostgreSQL, `LOAD DATA` in MySQL) into a staging table followed by set-based SQL for large ones; set-based `INSERT ... SELECT` and `UPDATE ... FROM` are also the right answer when the transformation can be expressed in SQL. Stay with JPA when each row needs domain validation, cascades to children, lifecycle callbacks, auditing or events that are expensive to reproduce, and the volume is modest after batching is fixed. The decision should be explicit about what is lost when bypassing: callbacks, optimistic versioning conventions, cache invalidation and outbox events must be handled by hand.

### What a weak answer misses

- It sets `hibernate.jdbc.batch_size` and expects batching, without knowing identity generation disables it for inserts.
- It cannot explain why Hibernate needs the ID at `persist` time.
- It fixes the round trips and ignores the persistence-context growth that causes the memory rise and the slow tail.
- It forgets `order_inserts`, the driver-level rewrite, and the `merge`-instead-of-`persist` trap for assigned IDs.
- It never verifies that batching is actually happening, and never considers that JPA is the wrong tool at this volume.

Related: S09 (dirty checking and persistence-context cost), S22 (chunked, restartable batch jobs), S13 (versioning under concurrent writers), D04 and D25 (ID generation strategies), D11 (lock ordering), D38 (bulk-load throughput on the database side).
