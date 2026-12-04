# 06 — Solution: Live-Event Launch — Entitlement and Concurrent-Stream Limits (Disney+)

Staff-level reference guide for `06-problem-live-event-entitlement.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The best protection for a dependency is not calling it. Entitlement facts travel in the viewer's access token and in a pre-warmed Redis copy, event rules live in an in-process cache that refreshes in the background, and the playback token is validated at the CDN edge, so a session start needs one Redis script and one signature. Every remaining remote call has a timeout, a semaphore bulkhead, a circuit breaker, and a fallback that favours the paying viewer: allow from cached data, verify denials against the source, fail open on the stream limit. Heartbeats run in a separate deployment, touch Redis first, and hand telemetry to Kafka through a producer that is configured to drop rather than block. Existing viewers always outrank new ones.

---

## 1. High-level design

```
        50M devices                                   CDN edge
   (heartbeat interval and retry                 validates playback token
    backoff are server-controlled)               signature + expiry locally
            |                                              ^
            v                                              | token
   +--------------------------------------------+          |
   | API Gateway: authn (JWT, local JWKS),      |          |
   | per-route concurrency limits, admission    |          |
   | control, Retry-After with jitter           |          |
   +-----------+--------------------+-----------+          |
               | session start /    | heartbeat            |
               | token refresh      |                      |
               v                    v                      |
   +----------------------+  +----------------------+      |
   | Playback Auth Service|  | Heartbeat Service    |      |
   | (own deployment)     |  | (own deployment)     |      |
   | Caffeine: event cfg, |  | 1. Redis slot extend |      |
   | JWKS, signing keys   |  | 2. non-blocking      |      |
   +--+------+-------+----+  |    Kafka hand-off    |      |
      |      |       |       +-----+-----------+----+      |
      |      |       +-------------|-----------|-----------+
      |      |  Lua acquire        | extend    | produce (acks=1, drop on full)
      |      v                     v           v
      |  +-----------------------------+   +--------------------------+
      |  | Redis Cluster               |   | Kafka playback.heartbeats|
      |  |  streams:{acct}  (ZSET)     |   | 256 partitions, RF=3     |
      |  |  ent:{acct}      (pre-warmed|   +-----+--------------+-----+
      |  |                   + events) |         |              |
      |  +-----------------------------+         v              v
      |                                   Concurrency       Lake sink
      | bulkhead + circuit breaker        aggregator        (may lag
      v (cache miss / denial check only)  (real time,       for hours)
   +----------------------+               may skip)
   | Entitlement Service  |<---- entitlement.changed events (billing outbox, see topic 01)
   +----+------------+----+      -> write-through to Redis, versioned
        |            |
        v            v
   PostgreSQL     read replicas
   primary        (lag-aware routing)
```

### Session start (write path)

1. Gateway verifies the access JWT with locally cached keys. The token carries `plan`, `products`, `max_streams`, `ent_ver`, and `country` claims (issued at login and refresh, 1-hour TTL).
2. Playback Auth reads the event configuration (product code, geo and blackout rules) from an in-process Caffeine cache. Never a remote call on the request path.
3. Entitlement: read `ent:{acct}` from Redis (pre-warmed, kept fresh by events). On a miss or Redis failure, fall back to the token claims. Only a **denial** triggers a bounded check against the Entitlement Service.
4. Stream slot: one Lua script on `streams:{acct}` (purge expired, count, add). Redis unavailable means fail open with a short-lived token.
5. Sign a playback token (10 minutes; 2 minutes if any step was degraded). Respond with the token and the heartbeat interval.

### Heartbeat (the high-volume path)

1. Heartbeat Service runs the same idempotent slot script to extend (or self-heal) the slot.
2. The heartbeat is offered to the Kafka producer; if the producer cannot take it immediately, it is counted and dropped.
3. The response carries `nextHeartbeatSec` (the server's backpressure lever) and, when due, a refreshed playback token.

### Read path

Token validation is local at the CDN edge and the DRM licence service (public keys distributed in advance). Dashboards read aggregates produced by the concurrency consumer. Nothing on the viewing path reads PostgreSQL.

---

## 2. Low-level design

### API contracts

```
POST /v1/playback/sessions
Headers: Authorization: Bearer <access JWT>
Body:    { "sessionId": "<client uuid>", "contentId": "evt_final_2026", "deviceId": "d_91", "drm": "widevine" }
201:     { "sessionId": "...", "playbackToken": "<jws>", "expiresInSec": 600,
           "heartbeatIntervalSec": 30, "manifestUrl": "https://cdn.../master.m3u8" }
403:     { "code": "NOT_ENTITLED", "upsell": "sports_addon" }
403:     { "code": "GEO_BLOCKED" }
409:     { "code": "STREAM_LIMIT_REACHED", "limit": 2, "activeDevices": ["Living room TV", "Pixel 9"] }
503:     { "code": "BUSY" }   Retry-After: 4          # jittered per response

POST /v1/playback/sessions/{sessionId}/heartbeat
Body:    { "positionMs": 5123000, "bitrateKbps": 4200, "bufferingMs": 0, "cdn": "a" }
200:     { "nextHeartbeatSec": 30, "playbackToken": null }
200:     { "nextHeartbeatSec": 120, "playbackToken": "<jws>" }     # degraded mode + refresh
410:     { "code": "SESSION_REVOKED", "reason": "STREAM_LIMIT" }

DELETE /v1/playback/sessions/{sessionId}                           # best effort; TTL is the real cleanup
```

`sessionId` is generated by the client, so a retried session start is idempotent: the script finds the member already present and extends it.

### Schemas and keys

PostgreSQL (owned by billing/entitlements; the source of truth):

```sql
CREATE TABLE account_entitlement (
    account_id    BIGINT       NOT NULL,
    product_code  VARCHAR(32)  NOT NULL,            -- 'base', 'sports_addon'
    plan_tier     VARCHAR(16)  NOT NULL,
    max_streams   SMALLINT     NOT NULL,
    status        VARCHAR(16)  NOT NULL,            -- ACTIVE, GRACE, CANCELLED
    valid_from    TIMESTAMPTZ  NOT NULL,
    valid_until   TIMESTAMPTZ  NOT NULL,
    version       BIGINT       NOT NULL,            -- monotonically increasing per account
    updated_at    TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (account_id, product_code)          -- the only hot query is by account_id
);

-- Expiry sweeper and pre-warm export only; partial so it stays small.
CREATE INDEX ix_entitlement_expiring ON account_entitlement (valid_until) WHERE status = 'ACTIVE';
```

Redis Cluster:

| Key | Type | Content | TTL |
|---|---|---|---|
| `ent:{<acct>}` | string (compact JSON or protobuf) | products, max_streams, `version`, `softExpiry` | 24 h plus up to 20% jitter; refreshed by `entitlement.changed` events |
| `ent:neg:{<acct>}` | string | "no entitlement as of version N, verified at T" | 60 s |
| `streams:{<acct>}` | sorted set | member = sessionId, score = expiry epoch ms | 2x slot TTL, reset on every write |

The braces are Redis Cluster hash tags: all keys for one account map to one slot, so a script can touch them together.

Kafka topic `playback.heartbeats`: key = `sessionId` (uniform spread; no cross-session ordering needed), 256 partitions, RF 3, `min.insync.replicas=1`, `retention.ms` 6 hours with `retention.bytes` set per partition, lz4 compression at the producer.

### Stream-slot script (atomic acquire, extend, and self-heal)

```lua
-- KEYS[1] = streams:{acct}
-- ARGV[1] = now ms, ARGV[2] = new expiry ms, ARGV[3] = limit, ARGV[4] = sessionId, ARGV[5] = key TTL ms
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])             -- reclaim dead devices
if redis.call('ZSCORE', KEYS[1], ARGV[4]) then                        -- already holds a slot: extend
    redis.call('ZADD', KEYS[1], ARGV[2], ARGV[4])
    redis.call('PEXPIRE', KEYS[1], ARGV[5])
    return 1
end
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[4])
redis.call('PEXPIRE', KEYS[1], ARGV[5])
return 1
```

### Key classes: Bulkhead, Circuit Breaker, fallback

```java
@Service
public class PlaybackAuthorizer {
    private final EventConfigCache eventConfig;        // Caffeine, async refresh
    private final EntitlementGateway entitlements;
    private final StreamSlotGateway slots;
    private final PlaybackTokenIssuer tokens;

    public PlaybackGrant authorize(PlayRequest req, AccountContext ctx) {
        EventConfig cfg = eventConfig.get(req.contentId());                  // in-process; never remote here
        if (!cfg.allowedIn(ctx.country())) throw new GeoBlockedException();  // rights rule: never fails open

        Entitlement ent = entitlements.lookup(ctx, cfg.productCode());       // Redis -> claims fallback
        if (!ent.allows(cfg)) {
            // Asymmetric trust: allow from cached data, verify a denial against the source (bounded).
            ent = entitlements.verifyDenial(ctx, cfg.productCode()).orElse(ent);
            if (!ent.allows(cfg)) return PlaybackGrant.denied(DenyReason.NOT_ENTITLED);   // no exception: see J5
        }

        SlotResult slot = slots.acquire(ctx.accountId(), req.sessionId(), ent.maxStreams());
        if (slot == SlotResult.LIMIT_REACHED) return PlaybackGrant.denied(DenyReason.STREAM_LIMIT);

        boolean degraded = ent.degraded() || slot == SlotResult.GRANTED_DEGRADED;
        return tokens.issue(ctx, req, cfg, degraded ? Duration.ofMinutes(2) : Duration.ofMinutes(10));
    }
}

@Component
class EntitlementGateway {
    private final EntitlementCache cache;              // Redis read, stale-while-revalidate (section 4.2)
    private final EntitlementClient client;            // HTTP, connect 100 ms / response 250 ms timeouts
    private final Counter degradedLookups;

    @CircuitBreaker(name = "entitlementCache", fallbackMethod = "fromTokenClaims")
    public Entitlement lookup(AccountContext ctx, String productCode) {
        return cache.get(ctx.accountId()).orElseGet(() -> Entitlement.fromClaims(ctx.claims()));
    }

    Entitlement fromTokenClaims(AccountContext ctx, String productCode, Throwable t) {
        degradedLookups.increment();
        return Entitlement.fromClaims(ctx.claims()).markDegraded();
    }

    /** Called only for denials. Small bulkhead: if the source is slow or full, the denial stands. */
    @CircuitBreaker(name = "entitlement", fallbackMethod = "noVerification")
    @Bulkhead(name = "entitlement", type = Bulkhead.Type.SEMAPHORE)
    public Optional<Entitlement> verifyDenial(AccountContext ctx, String productCode) {
        if (cache.recentlyVerifiedNegative(ctx.accountId())) return Optional.empty();   // ent:neg:{acct}, 60 s
        Entitlement fresh = client.fetchFromPrimary(ctx.accountId());
        cache.put(fresh);                                                               // versioned write
        return Optional.of(fresh);
    }

    Optional<Entitlement> noVerification(AccountContext ctx, String productCode, Throwable t) {
        return Optional.empty();
    }
}

@Component
class StreamSlotGateway {
    private static final Duration SLOT_TTL = Duration.ofSeconds(150);        // 5 x heartbeat interval
    private final StringRedisTemplate redis;
    private final RedisScript<Long> script;                                   // the Lua above
    private final Clock clock;

    @CircuitBreaker(name = "slots", fallbackMethod = "failOpen")
    public SlotResult acquire(long accountId, String sessionId, int limit) {
        long now = clock.millis();
        Long granted = redis.execute(script, List.of("streams:{" + accountId + "}"),
                Long.toString(now), Long.toString(now + SLOT_TTL.toMillis()),
                Integer.toString(limit), sessionId, Long.toString(2 * SLOT_TTL.toMillis()));
        return Long.valueOf(1).equals(granted) ? SlotResult.GRANTED : SlotResult.LIMIT_REACHED;
    }

    /** Commercial control, not a security boundary: never block a viewer because Redis is unwell. */
    SlotResult failOpen(long accountId, String sessionId, int limit, Throwable t) {
        return SlotResult.GRANTED_DEGRADED;
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Entitlement on the hot path | Claims in the access JWT + pre-warmed Redis copy kept fresh by events | Removes the database and the Entitlement Service from session start; survives their failure | **Cache-aside with TTL**: cold start and expiry stampedes (K1), and the database sits one cache flush away from 250,000 queries/s. **Call the service every time**: couples the event to its p99 |
| Source of truth | PostgreSQL primary + replicas | Purchases and plan changes are transactional and low volume | **Cassandra/DynamoDB as the source**: fine for the read shape, but billing needs multi-row transactions; use a key-value copy for reads rather than move the source |
| Stream slots | Redis Cluster sorted sets + Lua | Atomic check-and-add at about 2 million ops/s, TTL-based reclamation | **PostgreSQL rows**: 1.67 million writes/s of throwaway state. **Per-pod memory**: not shared across pods. **Kafka-derived counts**: lag makes the limit wrong exactly under load. **DynamoDB conditional writes**: workable, far costlier at this write rate |
| Local cache | Caffeine with `refreshAfterWrite` | Hot single keys (event config, keys) served with zero network and no stampede | **Redis for everything**: a network hop and a shared failure for data that changes once an hour. **`ConcurrentHashMap`**: unbounded (J6) |
| Resilience | Resilience4j semaphore bulkheads, circuit breakers, fallbacks; explicit client timeouts | Bounded concurrency and latency per dependency inside the process | **Hystrix**: in maintenance mode for years. **Service mesh only** (outlier detection, retries): useful and complementary, but it cannot run a business fallback such as "use token claims" |
| Playback token | Signed JWS validated at the CDN edge and DRM service | 50 million viewers refresh segments without any call to origin | **Opaque token + introspection call**: puts origin on the path of every segment or licence request |
| Telemetry bus | Kafka, `acks=1`, drop on pressure | Absorbs 1.67 million events/s, decouples dashboards and lake from the request path | **Synchronous write to a metrics store**: couples heartbeats to it. **`acks=all`, idempotent, blocking**: durability the data does not need, bought with viewer-facing risk (K3) |
| Web runtime | Spring MVC on Tomcat, Java 21; virtual threads only after a pinning audit, with semaphores as limits | Simple blocking code; virtual threads remove the thread ceiling for I/O waits | **WebFlux/Netty everywhere**: solves blocking but costs the team a programming model; reasonable for the Heartbeat Service alone if it is rewritten |
| GC | Generational ZGC, fixed heap | Pause times independent of live-set size during surges | **G1 defaults**: acceptable after the allocation fixes in J5; ZGC needs more headroom and CPU |
| Deployment | Separate deployments for session start and heartbeat | Bulkhead at the process level: a session-start problem cannot starve heartbeats | **One deployable**: the J1 incident |

---

## 4. Production code and configuration

### 4.1 Resilience4j and client timeouts

```yaml
resilience4j:
  circuitbreaker:
    instances:
      entitlement:
        sliding-window-type: TIME_BASED
        sliding-window-size: 10                      # seconds
        minimum-number-of-calls: 100                 # no decisions on a handful of calls
        failure-rate-threshold: 50
        slow-call-duration-threshold: 200ms
        slow-call-rate-threshold: 50
        wait-duration-in-open-state: 5s
        permitted-number-of-calls-in-half-open-state: 10
        automatic-transition-from-open-to-half-open-enabled: true
        ignore-exceptions:
          - io.github.resilience4j.bulkhead.BulkheadFullException   # our own shedding is not their failure
      slots:
        sliding-window-type: TIME_BASED
        sliding-window-size: 5
        minimum-number-of-calls: 200
        failure-rate-threshold: 30
        slow-call-duration-threshold: 50ms
        slow-call-rate-threshold: 50
        wait-duration-in-open-state: 2s
        permitted-number-of-calls-in-half-open-state: 50
  bulkhead:
    instances:
      entitlement:
        max-concurrent-calls: 20                     # denial verification only
        max-wait-duration: 0                         # never queue; fall back immediately

spring:
  data:
    redis:
      timeout: 50ms                                  # command timeout
      connect-timeout: 200ms
      lettuce:
        cluster:
          refresh:
            adaptive: true                           # follow failovers and slot moves
            period: 30s

server:
  tomcat:
    threads:
      max: 200
    accept-count: 50                                 # short queue: overload becomes fast refusals, not waiting
    max-connections: 2000
```

### 4.2 Stampede-proof caches

In-process, for the handful of very hot keys:

```java
@Component
class EventConfigCache {
    private final LoadingCache<String, EventConfig> cache;

    EventConfigCache(EventConfigClient client, Executor refreshExecutor) {
        this.cache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .refreshAfterWrite(Duration.ofSeconds(10))     // one background reload; readers get the old value
                .expireAfterWrite(Duration.ofHours(6))          // survive a long config-service outage
                .executor(refreshExecutor)
                .recordStats()
                .build(client::fetch);                          // concurrent first loads of a key are coalesced
    }
    EventConfig get(String contentId) { return cache.get(contentId); }
}
```

Shared, for per-account entitlements (stale-while-revalidate with a single refresher):

```java
@Component
class EntitlementCache {
    private static final Duration HARD_TTL = Duration.ofHours(24);
    private final StringRedisTemplate redis;
    private final EntitlementCodec codec;
    private final Executor refreshExecutor;            // bounded, rejects when full
    private final EntitlementClient client;
    private final Clock clock;

    Optional<Entitlement> get(long accountId) {
        String raw = redis.opsForValue().get("ent:{" + accountId + "}");
        if (raw == null) return Optional.empty();                         // caller falls back to token claims
        Entitlement e = codec.decode(raw);
        if (e.softExpiry().isBefore(clock.instant())) refreshInBackground(accountId);
        return Optional.of(e);                                            // possibly stale, never blocking
    }

    private void refreshInBackground(long accountId) {
        Boolean won = redis.opsForValue()
                .setIfAbsent("ent:lock:{" + accountId + "}", "1", Duration.ofSeconds(5));   // one refresher cluster-wide
        if (!Boolean.TRUE.equals(won)) return;
        try {
            refreshExecutor.execute(() -> put(client.fetch(accountId)));
        } catch (RejectedExecutionException full) {
            // refresh is best effort; the stale value stays valid until HARD_TTL
        }
    }

    void put(Entitlement e) {                                             // also used by the event consumer
        long jitter = ThreadLocalRandom.current().nextLong(HARD_TTL.toMillis() / 5);
        // Lua compare-and-set on version so an older value never overwrites a newer one (script omitted)
        redis.execute(SET_IF_NEWER, List.of("ent:{" + e.accountId() + "}"),
                codec.encode(e), Long.toString(e.version()), Long.toString(HARD_TTL.toMillis() + jitter));
    }
}
```

### 4.3 Heartbeat path: Redis first, telemetry never blocks

```java
@Service
class HeartbeatHandler {
    private final StreamSlotGateway slots;
    private final HeartbeatTelemetry telemetry;
    private final HeartbeatPolicy policy;              // dynamic interval, degraded-mode flag

    HeartbeatAck handle(Heartbeat hb, AccountContext ctx) {
        // 1. Correctness: keep (or re-create) the slot. Same idempotent script as session start.
        SlotResult slot = slots.acquire(ctx.accountId(), hb.sessionId(), ctx.maxStreams());
        // 2. Telemetry: best effort, cannot delay or fail the response.
        telemetry.offer(hb);
        return slot == SlotResult.LIMIT_REACHED && !policy.degraded()
                ? HeartbeatAck.revoked()
                : HeartbeatAck.ok(policy.nextIntervalSec());
    }
}

@Component
class HeartbeatTelemetry {
    private final KafkaTemplate<String, byte[]> kafka;
    private final HeartbeatSampler sampler;            // keep 1 in N when shedding
    private final Counter dropped, failed;

    void offer(Heartbeat hb) {
        if (!sampler.keep(hb)) { dropped.increment(); return; }
        try {
            kafka.send("playback.heartbeats", hb.sessionId(), hb.toBytes())
                 .whenComplete((result, ex) -> { if (ex != null) failed.increment(); });
        } catch (RuntimeException e) {                 // buffer full or metadata unavailable past max.block.ms
            failed.increment();
        }
    }
}
```

```yaml
spring:
  kafka:
    producer:
      acks: "1"                                   # telemetry: leader ack is enough
      compression-type: lz4
      batch-size: 131072
      buffer-memory: 134217728                    # 128 MB
      properties:
        enable.idempotence: false                 # explicit; idempotence requires acks=all
        linger.ms: 20
        max.block.ms: 20                          # default 60000 would park request threads for a minute
        request.timeout.ms: 3000
        delivery.timeout.ms: 10000                # stale telemetry is worthless; give up quickly
```

### 4.4 Virtual threads with an explicit limit

```java
/** With virtual threads the thread count limits nothing; the semaphore is the bulkhead. */
@Component
class DrmLicenceGateway {
    private final Semaphore permits = new Semaphore(64);
    private final ExecutorService vendorPool =                       // platform threads: the SDK pins (J4)
            new ThreadPoolExecutor(64, 64, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(64),
                                   new ThreadPoolExecutor.AbortPolicy());
    private final VendorDrmSdk sdk;

    LicenceHint preauthorize(String sessionId) throws Exception {
        if (!permits.tryAcquire()) throw new BulkheadFullException("drm");     // app-defined; shed, do not queue
        try {
            return vendorPool.submit(() -> sdk.preauthorize(sessionId))        // blocking inside synchronized,
                             .get(300, TimeUnit.MILLISECONDS);                 // but on a platform thread
        } finally {
            permits.release();
        }
    }
}
```

### 4.5 JVM flags

```
-XX:+UseZGC -XX:+ZGenerational
-Xms6g -Xmx6g -XX:+AlwaysPreTouch                 # fixed heap, pages touched at start, no resize during the surge
-XX:MaxDirectMemorySize=512m
-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps -XX:+ExitOnOutOfMemoryError
-XX:NativeMemoryTracking=summary
-XX:StartFlightRecording=disk=true,maxage=30m,maxsize=500m,settings=default
-Xlog:gc*,safepoint:file=/var/log/gc.log:time,uptime:filecount=5,filesize=50m
```

Container memory limit 9 GiB: 6 GB heap + direct memory + metaspace + thread stacks + GC structures + allocator overhead.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Capacity and pre-scaling

**Session starts.** Assume about 1.5 ms of CPU per request (one ES256 verification, one signature, one Redis script, serialization). An 8-vCPU pod at 100% is 8,000 ms / 1.5 ms = about 5,300 requests/s; plan at 50% utilisation, so about 2,500/s. Burst of 250,000/s needs 100 pods; with token refreshes (83,000/s, cheaper) and zone-loss headroom, provision about **200 pods**.

**Heartbeats.** About 0.3 ms CPU each (token already verified at the gateway, one Redis script, one producer append). 8,000 / 0.3 = about 26,000/s at 100%, 13,000/s at 50%. 1.67 million/s needs about 130 pods; provision about **200**.

**Redis.** Slot operations: 1.67M extends + up to 0.25M acquires = about 1.9 million scripts/s. At a conservative 50,000–80,000 script executions/s per primary, that is 25–40 primaries; provision **40 primaries, each with a replica**. Memory is small: 50M slot entries at about 150 bytes = about 7.5 GB, plus entitlements 45 GB raw, roughly 90 GB with overhead. CPU, not memory, sizes the cluster.

**Kafka.** 333 MB/s uncompressed, about 110 MB/s after lz4. At a target of a few MB/s per partition and for consumer parallelism: **256 partitions**. Disk: 110 MB/s x 3 replicas = 330 MB/s = about 1.2 TB/hour; 6-hour retention is about 7 TB.

**Database if the cache were cold.** 250,000 lookups/s against replicas that each serve perhaps 20,000 simple primary-key reads/s is 13 replicas at 100% utilisation, with no headroom. This number is why the design refuses to depend on cache hits (A2, K1).

**Why autoscaling cannot help.** The ramp from baseline to peak takes minutes; adding capacity takes minutes too (node provisioning, image pull, JVM start, JIT warm-up, connection establishment), and the signal that triggers it arrives after the load. New pods also arrive cold: an un-JITted JVM serves a fraction of its steady-state throughput, and thousands of pods opening connections at once is its own surge. So: **pre-scale on a schedule** to the forecast peak plus margin hours ahead, warm the pods (synthetic traffic, pre-opened connections, primed caches), freeze scale-in for the event window, pre-warm load balancers and Redis, and rehearse with a full-scale load test. Autoscaling remains as a safety net for under-forecasting, scale-out only.

#### A2. Shrinking the hot path

| Dependency today | Needed per request? | Replacement |
|---|---|---|
| JWKS endpoint for token validation | No | Keys cached in-process, refreshed in the background; parsed once (J5) |
| Entitlement Service -> Redis -> replica | No | Claims in the access token; pre-warmed `ent:{acct}` in Redis kept current by events; service called only to verify denials |
| Geo service | No | Country resolved at the edge (CDN or gateway header) and/or stored as a token claim |
| Event configuration service | No | Caffeine with background refresh; last known good value on failure |
| Redis slot script | **Yes** | The one genuinely shared, mutable fact |
| Signing key service / KMS | No | Signing keys loaded at start and rotated in the background; sign locally |
| DRM licence service | Not on session start | The player calls it directly with the playback token |
| Kafka | No | Telemetry is asynchronous and droppable |

Minimum: **one Redis round trip and local CPU**. Each dependency removed is one fewer timeout, bulkhead, and breaker to get right, and one fewer team whose capacity plan must match yours. The Staff answer leads with removal and treats resilience patterns as protection for whatever could not be removed.

#### A3. Concurrent-stream limit

- **Structure and atomicity.** Sorted set per account, member = sessionId, score = expiry time. A Lua script (section 2) purges expired members, checks cardinality, and adds, all inside Redis's single-threaded execution, so 200 pods cannot interleave a check and an add. Doing `ZCARD` then `ZADD` from the application is a check-then-act race that lets two devices take the last slot.
- **Dead devices.** No explicit release is needed. The slot's score is its expiry; heartbeats push it forward; if they stop, the next script run for that account purges it. TTL is several heartbeat intervals (150 s for a 30 s interval) so that a few lost heartbeats do not free the slot (K6).
- **Failover losing a second of writes.** Redis replication is asynchronous, so the promoted replica may lack recent adds and extensions. Lost extensions are harmless (the older expiry is still in the future). A lost add means a playing session has no entry. Because heartbeats run the same acquire-or-extend script, the next heartbeat silently re-adds the session. The limit may be under-enforced for one interval. Nobody is ejected.
- **Redis down for 40 seconds: fail open.** The limit protects revenue statistically; it is not a rights or security control. Failing closed converts an infrastructure fault into a black screen for paying viewers during the most valuable minutes of the year. Under fail-open, new sessions get a short (2-minute) token marked degraded, and heartbeats do not revoke. When Redis returns, sessions re-register through their heartbeats. If an account then exceeds its limit, do not eject a playing stream immediately: deny **new** starts for that account and let the excess drain, or enforce after the event. State the business reasoning explicitly; this is a product decision that engineering should surface, not make silently.

#### A4. Three stampedes

| Stampede | Mechanism | Mitigation |
|---|---|---|
| **Hot key expiry** | One key read by everyone expires; every request misses simultaneously and recomputes | Never let it expire under readers: in-process cache with `refreshAfterWrite` (one background reload, everyone else gets the previous value); coalesced first load; keep last known good |
| **Cold start (mass distinct misses)** | Cache is empty or was flushed; millions of different keys miss; coalescing does not help because the keys differ | Do not use cache-aside for this data: **pre-warm** from a snapshot export before the event and keep it current with change events; rate-limit and bulkhead the miss path; fall back to token claims instead of the database |
| **Synchronized expiry** | Entries written together with the same TTL all expire together (for example everything warmed at 18:00 with a 2-hour TTL dies at 20:00, mid-match) | TTL jitter (20%), stale-while-revalidate with a soft expiry, TTLs longer than the event, refresh driven by change events rather than by expiry |

A fourth relative, **cache penetration**: keys that have no value (free users) miss every time unless negatives are cached (K1).

#### A5. Staleness

Where a stale "not entitled" can come from after the purchase:
1. The access token in the client still has the old claims (up to 1 hour).
2. `ent:{acct}` in Redis holds the old value (24-hour TTL).
3. A negative entry `ent:neg:{acct}` (60 s).
4. A read replica that has not yet applied the purchase (8 s lag) is used to refill the cache — which then stores the stale value for hours. This is the nasty one: lag turned into a long-lived wrong answer.

Design for read-your-writes:
- **Push, do not wait for expiry.** The purchase transaction emits `entitlement.changed` through an outbox (topic 01). A consumer writes the new value into Redis with a version check and deletes the negative entry. Typical delay: well under a second.
- **Refresh the token.** The purchase response instructs the client to refresh its access token; the new claims include the add-on.
- **Verify denials against the primary.** If the cached answer is "no", `verifyDenial` asks the Entitlement Service, which reads the **primary** for this narrow case. Denials after verification are negatively cached for 60 s so free users cannot hammer the primary.
- **Versioned writes.** Cache writes carry `version`; an older version never overwrites a newer one, so a late replica read cannot undo the pushed value.

Cancellation: the viewer may keep watching until the cached entitlement is updated by the cancellation event (about a second), and in the worst case (event pipeline down) until the access token expires (1 hour), or the playback token (10 minutes) if the entitlement cache is correct. Over-serving a cancelled user for minutes costs almost nothing; under-serving a paying one costs a refund and a headline. Product and legal own that number; engineering sets token TTLs to honour it.

#### A6. Degradation ladder

Loosen in this order as pressure rises:
1. Raise the heartbeat interval via the response (30 s to 60 s to 120 s) and lengthen slot TTLs to match.
2. Sample telemetry to Kafka (keep 1 in 4); dashboards extrapolate.
3. Switch off non-essential features by flag: "continue watching" writes, watch-party sync, recommendations, device-name lookups in the 409 body.
4. Stop verifying denials (denials stand; upsell page explains).
5. Stream limit to fail-open; issue 2-minute degraded tokens.
6. Entitlement from token claims only; skip Redis.
7. Extend playback token TTL for existing sessions at the heartbeat response so refreshes fall away.
8. Shed new session starts with `503` and a jittered `Retry-After`, lowest-priority clients first (J7).

Never given up: token signature validation, geo and blackout rules (contractual and legal obligations, served from local data so they do not depend on a remote call; if the configuration cannot be refreshed, use last known good rather than open), and heartbeats' ability to keep existing viewers playing.

Rule of thumb for fail-open versus fail-closed: fail open where the cost of a wrong "yes" is small, bounded, and commercial; fail closed where it is legal, financial, or a security boundary. Each rung is a feature flag that has been exercised in a rehearsal, not a plan in a document.

#### A7. [Staff] Recovery is the dangerous part

**The second outage.** During the 30 seconds, clients queued retries and tokens expired. When the path returns, 50 million clients retry within the same second or two: 20 to 200 times the designed burst. Cold pods (restarted during the incident) have empty caches and unwarmed JITs. Breakers go half-open and are immediately overwhelmed; the path fails again; clients retry again, now synchronised by the failure itself. Players whose tokens expired stop at the CDN and add session starts on top. The system oscillates and cannot recover without intervention: a metastable failure, where the trigger is gone but the retry load sustains the outage.

**Client.** Exponential backoff with full jitter and a cap; honour `Retry-After`; a retry budget (for example no more than 10% extra requests over a window); keep playing from buffer and keep the old token as long as the CDN accepts it; never tie retries to a wall-clock boundary.

**Edge.** Admission control at the gateway: a global concurrency or rate ceiling on session starts just under proven capacity, excess answered immediately with `503` and randomised `Retry-After` (spread over 5–60 s), ramping the ceiling up as the backend proves healthy. Priority to heartbeats and refreshes over new starts. A grace window at the CDN: accept playback tokens expired by up to N minutes when a "degraded" flag is set in edge configuration, so existing viewers need nothing from origin at all.

**Server.** Tokens with TTLs longer than a plausible outage and refresh at half-life, so an outage shorter than half the TTL expires nobody; jitter token expiry (10 minutes plus or minus 20%) so refreshes never align; cheap rejection (shed before doing work; J7); slow-start on load balancers for new pods; half-open probes limited to a few calls. Server-side retries are capped or removed entirely on this path: one layer retries, the client.

**Operations.** A tested "big red switch" that sets degraded mode globally (longer intervals, fail-open, extended token grace). Rehearsed, with the expected graphs written down beforehand.

Also name the single points of failure this exposes: the signing keys (rotate ahead, distribute old and new public keys to the edge early), the event configuration source (last known good), a single Redis cluster (per-region clusters; accounts are sticky to a region), and the gateway's own rate-limit store (local token buckets, not a remote call per request).

### Java, Spring Boot, and concurrency

#### J1. Thread pool starvation

**Arithmetic.** Healthy: 2,500 req/s x 0.015 s = about 38 threads busy out of 200. When entitlement calls take 2 s: 500 session starts/s x 2 s = 1,000 threads wanted by that one endpoint. The pool has 200. All 200 are occupied within 200 / 500 = **0.4 seconds**. From then on, every request — heartbeats included — waits in Tomcat's accept queue behind session starts. Heartbeats take 2+ seconds to even begin; clients time out; slots are not extended; after the TTL the viewers are ejected; they press Play, adding session starts, which are the slow requests. Without a client timeout, threads are released only when the remote side answers, so the pool never drains. The Entitlement Service's slowness is caused or worsened by the same surge, so retries feed it.

The general lesson: with a shared thread pool, the slowest dependency owns all the threads. Capacity is not "threads / average latency"; it is governed by the path with the largest product of rate and latency.

**Early signals.** `tomcat_threads_busy_threads` against `tomcat_threads_config_max_threads`; per-endpoint latency diverging from per-dependency latency; client-side timer for the entitlement call (p99, in-flight count); queue time (time between accept and handler start) if the gateway records it; thread dumps showing most threads in the same socket-read frame. Alert on busy threads above 70% for 30 seconds and on dependency p99 above budget.

**Fix at three levels.**
1. **Call:** connect and response timeouts on every client (100 ms / 250 ms here). A timeout converts "blocked forever" into "blocked for at most 250 ms". Necessary, not sufficient: 500/s x 0.25 s = 125 threads still tied up.
2. **Process:** a **bulkhead** capping concurrent calls to that dependency (20–60), with zero wait, plus a circuit breaker so that when the dependency is failing, callers skip it entirely and go to the fallback. Now the dependency can hold at most its bulkhead's worth of threads.
3. **Deployment:** heartbeats and session starts in separate deployments with separate pools and separate scaling. An entire class of request can no longer starve another, whatever the bug.

Plus: remove the call from the path (A2), which is better than all three.

**Semaphore versus thread-pool bulkhead.**

| | Semaphore | Thread pool |
|---|---|---|
| How | Caller's own thread runs the call after taking a permit | Call is handed to a dedicated bounded pool; caller waits on a future |
| Overhead | Negligible | Context switch, queue, extra threads |
| Timeout | Needs the client's own timeout; cannot abandon a stuck call | Caller can stop waiting (the worker stays stuck until the client times out) |
| Context | Thread-locals (MDC, security, transactions) just work | Must be propagated |
| Use when | The client has reliable timeouts (HTTP, Redis); virtual threads | The callee cannot be given a timeout (legacy SDK), or pins virtual threads (J4) |

Raising `server.tomcat.threads.max` to 2,000 only delays saturation to 4 seconds and adds memory and context switching.

#### J2. The pool nobody chose

`CompletableFuture.supplyAsync(supplier)` without an executor uses `ForkJoinPool.commonPool()`. Its parallelism defaults to `availableProcessors() - 1`: **7 threads on an 8-vCPU pod**, shared by the whole JVM. It is designed for short CPU-bound tasks, not blocking I/O.

**Throughput ceiling.** Each request submits 3 blocking tasks of about 20 ms. Seven threads complete 7 / 0.02 = 350 tasks/s, or about 117 requests/s. Demand at event load is 500 session starts/s x 3 = 1,500 tasks/s. The queue grows without bound (the common pool's queues are unbounded), latency climbs to tens of seconds, and CPU stays near idle because everything is waiting on sockets. Meanwhile each Tomcat thread is parked in `join()`, so the request pool starves too (J1). At 30 requests/s the pool needed 1.8 threads, which is why nobody noticed.

`join()` from a non-pool thread just blocks. From **inside** a ForkJoinPool worker it may try to compensate by adding threads, which makes behaviour under load even harder to predict.

**With a 2-CPU limit.** `availableProcessors()` is 2, parallelism is 1, and `CompletableFuture` decides the common pool is too small to use: it runs each async task on a **new thread**. Now there is no bound at all: 1,500 thread creations per second, memory growth, and eventual `unable to create native thread`. The same code has two different failure modes depending on a container setting.

**Who else shares it.** Parallel streams, `CompletableFuture` `*Async` methods without an executor anywhere in the application or libraries, `Arrays.parallelSort`. One blocking parallel stream in a library can stall unrelated features.

**Pool-induced deadlock.** A fixed pool of N threads. Each request task submits subtasks to the **same** pool and blocks waiting for them. Under load, N request tasks occupy all N threads, each waiting on subtasks that sit in the queue and can never start because no thread is free. Nothing is locked, so no deadlock detector reports it; the thread dump shows every worker in `Future.get()`. Avoid by never blocking on work submitted to your own pool: use separate pools per tier, or compose without blocking.

**Platform-thread rewrite.** One bounded executor per dependency (thread-pool bulkheads), bounded queues with rejection, and deadlines:

```java
var ent  = CompletableFuture.supplyAsync(() -> entitlementClient.check(...), entitlementPool)
                            .orTimeout(250, TimeUnit.MILLISECONDS).exceptionally(t -> claimsFallback(ctx));
var slot = CompletableFuture.supplyAsync(() -> slots.acquire(...), redisPool)
                            .orTimeout(60, TimeUnit.MILLISECONDS).exceptionally(t -> SlotResult.GRANTED_DEGRADED);
return decide(ent.join(), slot.join());
```

Honest alternative: with geo and entitlement removed from the path (A2), there is one remote call left, and the correct amount of parallelism is none.

**Virtual-thread rewrite.** `Executors.newVirtualThreadPerTaskExecutor()` as the executor, with a semaphore per dependency as the limit (section 4.4), and the same timeouts. Blocking is cheap; concurrency is bounded by permits, not by pool size. `StructuredTaskScope` expresses fork-join-with-cancellation more cleanly but is a preview API in Java 21, so it needs `--enable-preview`.

#### J3. Circuit breaker and fallback design

**What counts as failure.** Timeouts, connection errors, 5xx, and **slow calls** (above 200 ms here — for a 200 ms SLO, a call that answers in 1.9 s is as bad as an error and far more damaging to thread availability). Not failures: business answers (`NotEntitled`, 4xx caused by the caller) and our own load shedding (`BulkheadFullException`), which is why it is in `ignore-exceptions`. Counting a full bulkhead as a dependency failure lets our own protection open the breaker.

**Window.** Time-based (10 s). A count-based window of 100 calls at 500 calls/s reflects only the last 200 ms and flaps on a brief blip; on a quiet pod the same 100 calls span minutes and react too slowly. `minimum-number-of-calls` prevents decisions on tiny samples: without it, 2 failures out of 3 calls after a deploy opens the breaker.

**Annotation order.** Resilience4j's Spring aspects nest, from outermost to innermost: `Retry ( CircuitBreaker ( RateLimiter ( TimeLimiter ( Bulkhead ( method ) ) ) ) )`. Consequences: every retry attempt passes through the breaker and is counted separately, so retries accelerate opening (good) and multiply load on a struggling dependency (bad: on this path, no server-side retries at all; the client retries). The bulkhead is inside the breaker, so its rejections are seen by the breaker unless ignored. `TimeLimiter` only works on asynchronous return types; for blocking calls the timeout must be the client's own.

**Fallback for entitlement.** In order: the pre-warmed Redis value; the access-token claims; and only if neither says yes, a bounded verification against the source. To avoid denying someone who paid five seconds ago: **allow from stale data, verify denials**. A stale "yes" over-serves someone for minutes; a stale "no" blocks a customer who just gave you money. The verification has its own small bulkhead and a 60-second negative cache so that non-subscribers cannot turn it into a stampede; if verification is unavailable, the denial stands and the client is told to retry shortly, because failing fully open on entitlement would give the event away for free.

A fallback must be cheaper and more reliable than the thing it replaces. A fallback that calls another remote service is a second dependency with its own failure mode.

**Synchronised breakers.** All pods see the same failure and open within the same second: load on the dependency drops to zero. After `wait-duration-in-open-state` they all go half-open together. If half-open admitted full traffic, the recovering dependency would receive the entire load at once, with cold caches, and fall over again. `permitted-number-of-calls-in-half-open-state` keeps probes small (10 per pod); the breaker closes only if those succeed. Even so, closing everywhere at once produces a step from 0 to 100%; mitigate with jittered wait durations per pod and with the dependency's own admission control. Also remember what open means for the caller: 100% of traffic is now on the fallback path, so the fallback must have been load-tested at full volume.

#### J4. Virtual threads and pinning

**What happened.** Virtual threads run on a small pool of carrier (platform) threads, a ForkJoinPool whose parallelism defaults to the number of available processors: **8**. Normally, when a virtual thread blocks on I/O it unmounts and its carrier runs another virtual thread. On JDK 21, a virtual thread that blocks while holding a monitor (inside a `synchronized` block or method) cannot unmount: it is **pinned**, and the carrier blocks with it. The vendor SDK does a socket read inside a `synchronized` method. Once eight requests are inside it concurrently, all eight carriers are blocked in the socket read. No carrier is left to run any other virtual thread: request handlers, the health endpoint, even the code that would complete other I/O. CPU is near zero because nothing can be scheduled. When the vendor responds, carriers free up and the service resumes — until the next eight. If one of the eight needed another virtual thread to make progress (for example to release a resource), it would be a true deadlock. The scheduler does not, in general, add carriers to compensate for this kind of pinning.

Load tests passed because the DRM stub answered in a millisecond; pinning costs nothing until the pinned operation is slow.

**Detection and versions.** On JDK 21: `-Djdk.tracePinnedThreads=full` (or `short`) prints a stack trace when a thread blocks while pinned; JFR records `jdk.VirtualThreadPinned` for pins longer than 20 ms by default. In a thread dump (`jcmd <pid> Thread.dump_to_file`), look for carrier threads (`ForkJoinPool-1-worker-N`) blocked in I/O. JDK 24 (JEP 491) changed monitors so that a virtual thread blocking inside `synchronized` unmounts normally; pinning remains for native frames and a few other cases, and the system property was removed in favour of the JFR event. JDK 21 through 23 are affected.

**Options with an unchangeable SDK.**
1. Run the SDK call on a dedicated, bounded **platform** thread pool; the virtual thread waits on the future, which is a normal unmounting block (section 4.4). This is the standard remedy.
2. Take the call off the request path (the player calls the licence service itself).
3. Upgrade to JDK 24 or later.
4. Raise `-Djdk.virtualThreadScheduler.parallelism`: buys a little headroom, fixes nothing.
5. Keep platform threads for this service. A legitimate choice: the Playback Auth path after A2 has one fast Redis call, so virtual threads gain little.

Also audit your own code and other libraries: older JDBC drivers and HTTP clients had `synchronized` around I/O; current versions of the common ones have moved to `ReentrantLock`.

**The new concurrency limit.** With a thread per request and no pool, the number of concurrent requests is unbounded, so every finite downstream resource becomes the choke point: Redis command queue, database pool, the vendor's rate limit, memory for in-flight request state. You must set limits deliberately: semaphores per dependency and an admission limit at the edge. A thread-pool bulkhead is the wrong tool because pooling virtual threads defeats their purpose (they are cheap to create and should not be reused), and the pool's size would again be the limit you were trying to remove. Use semaphore bulkheads.

**ThreadLocal caches.** Libraries that keep expensive reusable objects per thread (buffer recyclers, encoders, `SimpleDateFormat`) assumed a few hundred long-lived threads. With one short-lived virtual thread per request, each cache is created, used once, and discarded: the reuse disappears and allocation rate rises (J5); with very many concurrent virtual threads the copies also add up in memory. Check library guidance (Jackson, for instance, added pluggable buffer recycler pools for this reason) and prefer shared bounded pools. For passing request context, `ScopedValue` is the intended replacement but is still a preview API in Java 21.

#### J5. Allocation-rate GC pressure

**Why short pauses still hurt.** At 1.5 GB/s, with a young generation of a few gigabytes, G1 runs a young collection every 2–3 seconds. Three costs add up:
1. **Frequency:** an 80 ms pause every 2 seconds means 4% of all requests are caught by a pause; that alone moves p99 to "latency + 80 ms". Requests arriving during the pause queue and are then served in a burst, lengthening the tail further.
2. **Concurrent CPU:** GC threads (marking, refinement, remembered-set work) compete with request threads for the same 8 cores. In a container with a CPU limit, GC threads consume quota and trigger **CFS throttling** of the application threads — a stall that appears in no GC log.
3. **The feedback loop:** young-collection cost is proportional to **live** objects at collection time, not to garbage. When requests slow down (a dependency, a pause, throttling), more requests are in flight at each collection, so more objects are live, so more is copied to survivor space, so pauses lengthen, so requests slow down further. Survivor space overflows; request-scoped objects are **promoted prematurely** to the old generation; the old generation fills with what is really short-lived garbage, forcing concurrent cycles and mixed collections, and in the worst case a full collection.

**Finding the hot spots.**
- Metrics: allocation rate from Micrometer's `jvm.gc.memory.allocated` counter (rate per second), `jvm.gc.memory.promoted` (premature promotion shows as a rising promotion rate), `jvm.gc.pause` by cause, container CPU throttling counters.
- GC log (`-Xlog:gc*`): collection frequency, survivor occupancy and tenuring ages, "to-space exhausted".
- JFR in production: `jdk.ObjectAllocationSample` events give allocation by stack trace at low overhead; open the recording in JDK Mission Control and read the allocation flame graph. async-profiler in allocation mode is the alternative.

**Fixes, ranked by value.**
1. Parse the JWKS once into key objects and reuse them (building keys per request also burns CPU on key-factory work). Refresh in the background.
2. A single shared `ObjectMapper` (it is thread-safe once configured); creating one per call rebuilds serializer caches every time. Bind directly to records, not to tree models.
3. Stop logging bodies at INFO on the hot path. Log a sampled subset; use parameterised logging so strings are not built when the level is off.
4. Do not signal expected outcomes with exceptions. `NotEntitled` for 20% of requests means 20% of requests capture a stack trace (walking a deep Spring/Tomcat stack) and allocate it. Return a result type, as in section 2.
5. Then, and only then, tune: enough young generation that requests die young, fixed heap size, generational ZGC; more, smaller pods rather than larger heaps.

**Why failures cost more.** Failure paths allocate and compute more than success paths: exceptions with stack traces, error logging with full context, retries, fallbacks, larger error bodies. During an incident the proportion of failures rises, so cost per request rises exactly when capacity is short. Design the rejection path to be the cheapest path in the service: decide early, allocate nothing, log a counter, not a line.

**On ZGC.** Pauses are sub-millisecond regardless of live set, so the pause-related tail disappears. The pressure shows up differently: ZGC collects concurrently and needs headroom to stay ahead of allocation. If the application allocates faster than the collector reclaims, threads hit an **allocation stall** and block until memory is available — visible in the GC log as "Allocation Stall" and in JFR as `jdk.ZAllocationStall`. Generational ZGC (`-XX:+ZGenerational` on 21, the default mode from JDK 23) collects young objects cheaply and tolerates far higher allocation rates than the single-generation mode. Expect more CPU spent on GC and a larger heap for the same workload. Lowering the allocation rate helps under every collector.

#### J6. Memory leak during the event

**(a) Unbounded static map — leaks.** One entry per account ever seen by the pod, never removed. Fifty million accounts spread over a few hundred pods means each pod sees millions of distinct accounts over three hours; at roughly 1 KB per entry including object overhead, that is gigabytes. Bounded only by the number of accounts. Fix: Caffeine with `maximumSize` (or weight) and expiry — or delete it, since Redis already holds this data.

**(b) ThreadLocal list — leaks, and worse.** Tomcat's platform threads are pooled and live for the life of the process. The filter appends to a per-thread list on every request and never clears it: each of 200 threads accumulates one string per request it has ever served. At 2,500 requests/s that is 27 million entries over three hours. A `ThreadLocal` holding a single fixed-size value and never removed is bounded (value size x thread count) and is more a correctness risk than a memory one: the next request on that thread sees the previous request's data — a context bleed that becomes a security incident when the value is an account or tenant. It also pins the web application's class loader on redeploy in a shared container. Fix: `try { ... } finally { TRACE.remove(); }`, or do not use a thread-local. With virtual threads per request the bleed and accumulation vanish, but see J4 on thread-local caches.

**(c) Metric tagged with accountId — leaks.** A meter registry keeps every distinct meter (name plus tag set) forever. Each new account creates a new `Timer` with its own counters and, if percentiles or histograms are enabled, its bucket arrays: kilobytes each, millions of them. It also wrecks the metrics backend with unbounded series cardinality and makes each scrape enormous. Fix: only bounded tag values (outcome, plan tier, region); put identifiers in logs or traces; add a `MeterFilter.maximumAllowableTags` guard so a mistake degrades rather than leaks.

**(d) Listener per session — leaks.** The long-lived, singleton `eventConfigService` holds a strong reference to every lambda; each lambda captures its `session`. Sessions are therefore never collectable: 300 sessions/s per pod, each retaining its object graph. This is the classic lapsed-listener leak. A secondary effect: each configuration change now invokes millions of callbacks. Fix: do not register per-session listeners; have sessions read the current configuration when they need it. If registration is unavoidable, deregister in a `finally` or close hook.

**`OOMKilled` versus `OutOfMemoryError`.**
- `java.lang.OutOfMemoryError: Java heap space`: the JVM hit `-Xmx`. The problem is on the heap; a heap dump will show it. Other variants name their area: `Metaspace`, `Direct buffer memory`, `unable to create native thread`.
- `OOMKilled`, exit code 137: the **kernel** killed the process because the container's resident memory exceeded its cgroup limit. The JVM did not think it was out of memory. Either the heap limit plus everything else (metaspace, direct buffers, thread stacks, GC and JIT structures, allocator fragmentation) was sized above the container limit, or something outside the heap is growing. No heap dump is written and no Java exception appears.

Here the kill is at three hours with leaks (a) to (d) all on-heap, so the likely story is: heap grows to `-Xmx` (which, being set too close to the container limit, pushes resident memory over it once every heap page is touched), or the heap fills, GC thrashes, and the process is killed before it throws. Confirm rather than assume.

**Diagnosis, step by step.**
1. **Heap or not?** Graph heap used **after** collection (the floor of the sawtooth, for example `jvm_memory_used_bytes` for the old generation after GC, or `jvm_gc_live_data_size_bytes`) against container resident memory. A rising floor is a heap leak. A flat floor with rising resident memory is native.
2. **Heap, cheaply:** `jcmd <pid> GC.class_histogram` twice, 10 minutes apart, and diff. Growing counts of `Timer`, `ConcurrentHashMap$Node`, or your session class point straight at (a), (c), (d).
3. **Heap, precisely:** `jcmd <pid> GC.heap_dump /dumps/h.hprof` on a pod taken out of rotation (the dump stops the world for seconds on a multi-gigabyte heap). Open in Eclipse MAT: the dominator tree shows what retains the most; "path to GC roots" shows who holds it (a static field, a thread's `threadLocals`, the meter registry, the listener list).
4. **Heap, in production without a dump:** JFR's `jdk.OldObjectSample` with `path-to-gc-roots=true` samples long-lived objects and records their reference chains.
5. **Native:** start with `-XX:NativeMemoryTracking=summary`, then `jcmd <pid> VM.native_memory baseline` and later `VM.native_memory summary.diff`. Look at Class (metaspace: class loader leaks, runaway proxy or script class generation), Thread (count x stack size: thread leaks), GC, Code, and Other (which includes direct buffers). Direct memory is also visible through the `java.nio:type=BufferPool,name=direct` MBean and Micrometer's `jvm.buffer.memory.used`. Netty-based clients such as Lettuce use pooled direct buffers; leaks of unreleased buffers are covered in topic 08.
6. **Not tracked by NMT:** memory allocated by native libraries and glibc allocator fragmentation. If NMT's total is flat while resident memory climbs, suspect these; limiting `MALLOC_ARENA_MAX` or switching allocator is the usual remedy.

**Hour two, no code fix possible.**
- Estimate time to exhaustion from the growth slope per pod.
- **Staggered rolling restarts** well before that point: a small batch at a time, with connection draining, during a quiet moment in the match (not at a wicket or the innings break when everyone reconnects), keeping surge capacity. Restart resets the leak clock.
- If a flag can disable the leaking feature (per-account metrics, trace collection, the per-session listener), flip it.
- Raise the container memory limit if nodes have room, to buy time. Do not raise `-Xmx` without raising the limit.
- Do not take heap dumps on serving pods mid-event; capture one from a pod already removed from rotation.
- Afterwards: a soak test with production-like **cardinality** (tens of millions of distinct accounts), not just production-like request rate. All four leaks are invisible in a load test that replays 10,000 accounts.

#### J7. [Staff] Load shedding and priorities

**Order:** (1) heartbeats from existing viewers, (2) token refreshes, (3) new session starts, (4) catalogue browsing.

**Why.** A dropped heartbeat or refresh can interrupt someone who is already watching; that person then generates a new session start, the most expensive request type, so failing cheap high-priority work creates expensive low-priority work. A delayed new session start costs a viewer a few seconds of spinner and a retry. Browsing during a final is the least valuable and can be served from the CDN or a static fallback. Protecting work in progress over new work is the general rule: finish what you admitted before admitting more.

**Mechanisms.**
- **At the gateway:** separate concurrency limits per route class, so each class has guaranteed capacity and the lowest class is squeezed first. A global ceiling for session starts set just below tested capacity. Rejections are immediate `503`s with a randomised `Retry-After`.
- **Adaptive limits:** instead of a fixed number, adjust each pod's concurrency limit from observed latency (additive increase, multiplicative decrease, or a gradient on the ratio of baseline to current latency). The limit then tracks real capacity as dependencies slow down. Libraries implementing this pattern exist; a fixed semaphore tuned in a load test is the simpler starting point.
- **In the service:** deployment-level separation (J1) plus per-dependency bulkheads. Check the limit **before** doing any work: parsing, token verification, and logging for a request you are going to reject is wasted capacity.
- **Do not serve the dead:** clients send their deadline (or the gateway stamps arrival time); a request that has waited longer than the client's timeout is dropped unprocessed. Queues should be short and, under overload, served newest-first, because the oldest waiting request is the one most likely to have been abandoned. Propagate the remaining deadline to downstream calls as their timeout.
- **Tomcat settings:** `server.tomcat.threads.max` bounds concurrent work; `server.tomcat.accept-count` is the backlog of connections waiting when all threads are busy; `server.tomcat.max-connections` caps open connections. Large values turn overload into a long invisible queue: every request waits, then times out at the client after consuming a slot. Small values turn overload into fast refusals that the gateway converts into `503` plus `Retry-After`, which clients and load balancers can act on. Keep health checks on the management port so a saturated pod is not also declared dead and restarted, which removes capacity when it is most needed.

Measure the goal directly: "existing viewers interrupted per minute" is the event's primary SLO; session-start success rate is secondary.

### Database, transactions, and Kafka

#### K1. Cache stampede in code

**19:25 with an empty cache.** Every session start misses. 42,000/s rising to 250,000/s of distinct accounts fall through to the replicas, which can serve tens of thousands of lookups per second each. Connection pools in the Entitlement Service saturate, its latency climbs to seconds, callers time out and **retry**, and each retried request misses again because nothing was ever written to the cache — the write happens only after a successful read. The cache cannot warm because the database cannot answer, and the database cannot answer because the cache is cold. This is self-sustaining: the load that would fill the cache is the load preventing it from filling.

**Free users.** `repository.findByAccountId` returns `null` for an account with no entitlement, and the code "caches" `null`, which in practice stores nothing (or throws, depending on the client). Twenty percent of the audience therefore hits the database on **every** request: cache penetration. During the final that is up to 50,000 queries/s that can never be absorbed.

**Techniques.**

| Technique | What it does | Limits |
|---|---|---|
| Request coalescing (single flight) | Concurrent misses for the **same key** share one load | No help when the keys are all different (the cold-start case) |
| Stale-while-revalidate | Serve the old value past a soft expiry while one caller refreshes | Needs a value to exist; pair with a lock so only one refresher runs |
| Probabilistic early refresh | Each reader refreshes early with a probability that rises as expiry approaches, so refreshes spread out and one usually completes before expiry | Per-key; tuning needed; still cache-aside |
| TTL jitter | Breaks synchronised expiry | Does nothing for a cold cache |
| Negative caching | Store "no entitlement" with a short TTL | Must be invalidated on purchase (A5) |
| Miss-path bulkhead and rate limit | Caps database load from misses; excess gets a fallback | Requires a fallback |
| **Pre-warming and event-driven refresh** | The cache is populated before traffic and updated by change events; a miss is exceptional | Needs an export job, an event stream, and versioned writes |

**What to ship here.** Treat Redis as a **materialised copy**, not a cache: bulk-load all 150 million entitlements before the event from a snapshot (45 GB; an hour's job), keep it current with `entitlement.changed` events and versioned writes, set TTLs longer than the event with jitter, and use soft expiry with a single background refresher (section 4.2). Store negatives for 60 seconds. Put a bulkhead on whatever miss path remains, and fall back to token claims rather than to the database. Verify before the event that the copy is complete (row counts by shard, sampled comparisons), and gate the event's go/no-go on it. Operationally: no cache resizes or flushes in the freeze window.

**`@Cacheable(sync = true)`.** It makes concurrent callers for the same key **in one JVM** wait for a single computation instead of all computing. That handles the hot-single-key stampede inside a process. It does not coordinate across 200 pods (each computes once), does nothing for mass distinct-key misses, is not supported identically by every cache provider, cannot be combined with `unless`, and makes waiting callers block on the loader — so a slow load holds request threads (J1). It is a small tool, not a stampede strategy.

#### K2. Replica lag

**Why reads slow replication.** A streaming replica applies WAL in a single startup process. Two mechanisms hurt under read load:
- **Resource contention:** heavy queries compete with WAL replay for I/O and CPU, so replay falls behind.
- **Recovery conflicts:** replay sometimes needs to remove row versions (vacuum cleanup records) or take locks that a running query on the replica still needs. PostgreSQL can either **delay replay** until the query finishes, up to `max_standby_streaming_delay` (default 30 s) — lag grows — or **cancel the query** when that limit is reached — the `canceling statement due to conflict with recovery` error. Raising the delay trades freshness for fewer cancellations. `hot_standby_feedback = on` makes the replica report its oldest snapshot so the primary withholds cleanup the replica still needs: fewer conflicts, but long queries on a replica now cause bloat on the **primary**.

For this workload: replicas serving entitlement reads should run only short primary-key lookups (statement timeout of a second), with analytics and exports on a separate replica where a large delay is acceptable.

**Measuring lag.** On the primary, `pg_stat_replication` gives per-replica `sent_lsn`, `replay_lsn` and `write_lag` / `flush_lag` / `replay_lag`; byte lag is `pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)`. On the replica, `now() - pg_last_xact_replay_timestamp()` is the age of the last **replayed transaction**: if the primary has written nothing for five minutes, it reports five minutes of "lag" on a fully caught-up replica. Fix by comparing `pg_last_wal_receive_lsn()` with `pg_last_wal_replay_lsn()` first (equal means caught up), or by writing a heartbeat row on the primary every second and reading its age on the replica.

**Read-your-writes techniques.**
1. **Primary pinning by marker:** after a write for an account, set a short-lived marker (Redis key or a cookie) for longer than the worst expected lag; reads for marked accounts go to the primary.
2. **LSN tokens:** the write returns its commit LSN; a read may use a replica only if `pg_last_wal_replay_lsn()` has reached it, otherwise it waits briefly or goes to the primary. Precise, more plumbing.
3. **Do not read the database at all:** push the new state to where readers look (versioned write-through to Redis from the change event; refreshed token claims).

**Choice for purchase-then-play:** option 3 as the main path, with denial verification reading the **primary** as the safety net (A5). Never let a replica read populate a long-lived cache without a version check. Add lag-aware routing in the Entitlement Service: replicas above a lag threshold (say 5 s) are removed from rotation until they recover.

**[Staff] Primary as the bottleneck for sign-ups.** Must stay on the primary: the purchase transaction itself (payment reference, entitlement row, outbox row) — it is small, so keep it small. Move off: every read that does not need to be current (profile pages, plan catalogue, pre-warm exports go to replicas or caches); denial verification is rate-limited and negatively cached; non-critical writes in the purchase flow (marketing preferences, audit detail, welcome email) become events processed later; session and device state never lived there. Then give the primary fewer, larger backends through a connection pooler rather than thousands of idle connections from scaled-out pods, and consider a short sign-up queue ("you are in line") in front of the purchase step: sign-ups are the one flow where a visible wait is acceptable, and admission control protects the transaction path that makes money.

#### K3. The producer that blocked

**When `send()` blocks.** `KafkaProducer.send()` returns a future, but two steps run synchronously on the calling thread and are bounded by `max.block.ms` (default **60 seconds**):
1. **Waiting for metadata** — the topic's partitions and leaders. After a broker loss, while leadership moves or if the client cannot reach a bootstrap node, this can block.
2. **Waiting for buffer space** — the record accumulator is limited by `buffer.memory` (default 32 MB). If the sender thread cannot drain it (the partition leader is down, requests are timing out, the network is slow), the buffer fills. At 333 MB/s cluster-wide, a pod's share fills 32 MB within seconds. Every subsequent `send()` then blocks until space frees or 60 seconds pass.

So an "asynchronous" call parks every heartbeat thread for up to a minute: J1 again, with Kafka as the slow dependency.

**Why slots were lost.** The handler calls Kafka **before** Redis. Threads blocked in `send()` never reach `slots.extend`. After the slot TTL, entries expire; the next successful heartbeat finds no slot (or another device has taken it) and the viewer is ejected. A telemetry outage became a playback outage because an optional step was placed ahead of the essential one.

**Fixes.**
- Order by importance: Redis first, respond; telemetry last and best effort (section 4.3).
- `max.block.ms` of a few tens of milliseconds, and catch the resulting failure: count and drop.
- Short `delivery.timeout.ms` and `request.timeout.ms` so the buffer is not occupied by records nobody wants any more.
- Stronger isolation: a bounded in-memory queue between the request thread and a dedicated producer thread, so the request path cannot block on Kafka even for 20 ms; `offer()` fails when full.
- A sampler in front (keep 1 in N) for deliberate shedding, and a metric for dropped and failed sends so the loss is visible.
- Alert on `buffer-available-bytes`, `record-error-rate`, and `bufferpool-wait-time` from the producer.

**Settings for telemetry versus business events.**

| | Heartbeat telemetry | Trip or payment events (topics 01, 02) |
|---|---|---|
| Loss of an event | Acceptable; the next one arrives in 30 s | Unacceptable |
| `acks` | `1` (even `0` is defensible) | `all`, with `min.insync.replicas=2` |
| Idempotence | Off (requires `acks=all`); duplicates and reordering do not matter | On |
| On pressure | Drop | Never drop: events come from an outbox and are retried until delivered |
| Blocking | Never on a request thread | Not on a request thread either — the outbox relay blocks, not the user |
| `delivery.timeout.ms` | Seconds | Long (default 2 minutes) or effectively unbounded via the relay |

Choose the guarantee per stream. Applying payment-grade settings to telemetry buys nothing and exposes viewers to Kafka's availability.

#### K4. Consumer lag on the concurrency metric

**Why "just counters" is slow.** The consumer does a Redis `INCR` (or a database upsert) **per record**. At 1.67 million records/s, with a network round trip of even 0.2 ms each, one consumer thread manages about 5,000 records/s; 256 of them reach 1.3 million/s. It cannot keep up, by arithmetic. Other contributors: JSON deserialisation of every field when two are needed; small fetches (default `fetch.min.bytes` of 1 byte returns tiny batches when the consumer is fast, and default `max.poll.records` of 500 limits batch size); offsets committed too often.

**Fix throughput without adding partitions.**
- **Aggregate in memory per poll, flush once.** Count distinct sessions per (content, region, bitrate bucket) within the batch and write a handful of aggregate updates per poll instead of thousands of increments. For distinct viewers, use an approximate structure such as HyperLogLog per time bucket.
- Bigger batches: `max.poll.records` 5,000–10,000, `fetch.min.bytes` around 1 MB with `fetch.max.wait.ms` 100, larger `max.partition.fetch.bytes`.
- Cheap decoding: a compact binary format; read only the fields needed.
- Pipeline or batch the remaining external writes.
- Better still, **change what is measured**: derive concurrency from slot state (a sampled scan or a counter maintained by the slot script) or pre-aggregate at the Heartbeat Service (each pod emits one summary per second). A 1.67-million-per-second stream is the wrong input for one number.

**When discarding is right.** For a real-time metric, a four-minute-old heartbeat has no value; processing the backlog only delays the present. Options: the consumer checks each record's timestamp and skips anything older than 60 seconds without decoding the payload (skipping is far faster than processing, so it catches up quickly); or, with the group stopped, reset its offsets to latest. Keep a **separate consumer group** for the durable copy (the lake sink) that is allowed to lag for hours and must not skip. One topic, two groups, two policies. Show the skip count on the dashboard so a gap is not read as a drop in viewers.

**Rules for autoscaling signals.**
- Never scale **in** on a derived metric that can lag or go missing; absence of data must not read as absence of load. Freeze scale-in for the event window entirely.
- Scale on direct, local signals: CPU, in-flight requests, request rate at the load balancer.
- Any derived metric used for decisions carries its own freshness; if the data is older than a threshold, the signal is "unknown" and the last decision holds.
- Monitor lag in **time** (now minus the timestamp of the last processed record), not message count, and alert on it against the 60-second requirement.

#### K5. [Staff] Backpressure with 50 million producers

Kafka gives producers no feedback except blocking and quotas; consumers fall behind silently and the log absorbs the difference. With phones as the origin, each control point has to be chosen deliberately:

| Point | Mechanism | Cost |
|---|---|---|
| **Device** | Heartbeat response sets `nextHeartbeatSec`; raising 30 to 120 cuts volume fourfold within one interval, no client release needed | Coarser telemetry; slot TTL must scale with it (K6) |
| **Device** | Client-side batching of quality metrics; slot keep-alive stays tiny | Client complexity |
| **Gateway** | Rate limits per route; sample telemetry forwarding while always forwarding the slot extension | Sampled data; needs extrapolation |
| **Heartbeat Service** | Bounded hand-off queue and sampler; drop on full | Loss is by design; must be counted |
| **Producer** | Small `max.block.ms`, bounded `buffer.memory`, short delivery timeout | Loss under broker trouble |
| **Broker** | Client quotas throttle a producer by delaying its responses | Throttling shows up as producer back-pressure; only safe because the producer drops instead of blocking |
| **Consumer** | Skip stale records; aggregate; separate groups for real-time and durable use | Gaps in real-time data |

The principle: push the control as far upstream as possible. Telling 50 million devices to send less removes load from every layer; dropping at the consumer has already paid for transport and storage. And decide ahead of time **what** is dropped — telemetry detail first, never slot keep-alives.

**Retention sizing.** About 110 MB/s compressed x 3 replicas = 330 MB/s = about 1.2 TB/hour at peak. Six hours covers a consumer outage plus recovery: about 7 TB, plus 30–40% disk headroom. Set both `retention.ms` and `retention.bytes` (the latter is **per partition**) so a larger-than-forecast event deletes old data instead of filling disks: a full broker disk takes the broker down, which is far worse than losing old telemetry.

**Lag beyond retention.** The broker deletes segments regardless of whether any group has read them. A consumer whose committed offset now points before the earliest available offset gets an out-of-range error and applies `auto.offset.reset`: with `earliest` it resumes at the oldest retained record, with `latest` it jumps to the end. Either way the gap is skipped **without any error surfacing in the application** unless you set `none` and handle the exception. For the lake sink this is silent data loss. Guard with an alert on lag-in-time approaching a fraction of retention, and have the durable sink record offset continuity per partition so gaps are detectable afterwards.

#### K6. Slot correctness under heartbeat loss

**What happens.** With a 45-second TTL and a 30-second interval, a slot survives one missed heartbeat only if the next arrives within 15 seconds of schedule. Shedding 50% at random, the chance that a given viewer misses two in a row is 25% per pair of intervals; within a few minutes most viewers have lost their slot. The next heartbeat that gets through returns `410`, the player stops, the viewer presses Play, and you have converted shed heartbeats (the cheapest request) into session starts (the most expensive), tens of millions of them. Load shedding has amplified load.

**Redesign.**
- **TTL as a multiple of the interval:** 5x (150 s for 30 s). Reclaiming a dead device's slot a couple of minutes late is harmless; ejecting a live one is not.
- **Never shed the slot extension.** Shed the telemetry half of the heartbeat. The extension is one tiny Redis script; if even that must be reduced, reduce it by lengthening the interval for everyone, not by dropping at random.
- **Interval and TTL move together.** The heartbeat response sets `nextHeartbeatSec`; the server computes slot expiry as 5x the interval it just told that client to use.
- **Degraded mode:** a global flag under which heartbeats never return `410`, slot TTLs are long (10 minutes), new session starts fail open on the limit, and playback tokens are refreshed generously. Enforcement is suspended in favour of continuity and resumes when the flag clears.
- **Client behaviour:** a failed or timed-out heartbeat is retried with jittered backoff and is never a reason to stop playback while the playback token is valid.

**Missing slot, stream still playing.** The heartbeat runs the same acquire-or-extend script as session start (section 2). If the entry is gone and the account is under its limit, the session is silently re-added: self-healing after a failover, an expiry, or a degraded period. If the account is now at its limit because another device started in the gap, normal mode returns `410` to this session; in degraded mode, or within a grace period after a Redis failover, the playing session is allowed to continue and the newer one is the one refused at its next session start. An existing viewer is not interrupted to enforce a commercial rule after an infrastructure fault.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Unrelated endpoints time out when one dependency slows | Shared request thread pool; slowest path owns all threads | Client timeouts, semaphore bulkhead, circuit breaker with fallback, separate deployments |
| Latency in tens of seconds at 5% CPU after "making it parallel" | Blocking I/O on `ForkJoinPool.commonPool()` (processors minus one threads) | Explicit bounded executors per dependency, or virtual threads with semaphores; fewer remote calls |
| Whole pod frozen, carriers blocked under `synchronized` | Virtual-thread pinning on JDK 21–23 | Run the pinning call on a bounded platform pool; upgrade to JDK 24+; JFR `jdk.VirtualThreadPinned` |
| Virtual threads enabled, then downstream collapses | Thread pool was the hidden concurrency limit | Explicit semaphores and edge admission control |
| p99 triples with short GC pauses | High allocation rate: frequent collections, GC CPU and throttling, premature promotion | Remove per-request parsing, mapper creation, body logging, exceptions as control flow; then tune or use generational ZGC |
| `OOMKilled` hours into the event | Unbounded map, accumulating ThreadLocal, high-cardinality metric tags, per-session listeners; or native growth | Class histogram diff, heap dump and dominator tree, JFR old-object samples, NMT diff; bounded caches; staggered restarts as mitigation |
| Database melts at event start | Cold cache-aside; misses retry and never fill the cache; negatives uncached | Pre-warmed materialised copy with event-driven refresh, negative caching, miss-path bulkhead, token-claim fallback |
| Paid a minute ago, still "not entitled" | Stale token, stale cache, replica lag refilling the cache | Push versioned updates on purchase, refresh token, verify denials on the primary |
| Replica lag and cancelled queries under read load | WAL replay conflicts and contention | Short queries only, lag-aware routing, tune standby delay and feedback, separate analytics replica |
| Broker lost, viewers ejected | `send()` blocked on full buffer or metadata for `max.block.ms` before the Redis extend | Redis first; small `max.block.ms`; drop telemetry; `acks=1` |
| Dashboard shows viewers dropping; autoscaler scales in | Consumer lag on a per-record-write consumer; laggable metric used as scaling signal | Aggregate per batch, skip stale records, separate durable group; never scale in on derived metrics |
| Shedding heartbeats causes a reconnect storm | Slot TTL too close to the interval; random drops eject live viewers | TTL 5x interval, server-driven interval, never shed the slot extend, degraded mode |
| Second outage right after recovery | Synchronised retries and token expiry | Jittered backoff and `Retry-After`, admission control with ramp-up, token grace at the edge, half-open probes |
