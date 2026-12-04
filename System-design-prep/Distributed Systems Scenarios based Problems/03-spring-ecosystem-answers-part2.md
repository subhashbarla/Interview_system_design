# 03 — Answers, Part 2: Spring Ecosystem (S11–S20)

Staff-level reference answers for `03-spring-ecosystem-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## S11 — The second-level cache keeps serving yesterday's prices

### The 60-second answer

Hibernate's second-level cache (2LC) is invalidated only by writes that Hibernate itself performs, and only as precisely as Hibernate can identify the rows. An entity update through a session invalidates one entry. A bulk JPQL update cannot name the rows, so it clears the whole `Product` region on all 30 pods and the fleet reloads together. A nightly SQL script never passes through Hibernate, so nothing is invalidated and stale entries live until the region's time-to-live (TTL) or the next ORM write to that row: that is the "hours". The query cache made it worse because a cached query result is discarded whenever any row in any table it touches changes, and a hit only returns IDs that are then resolved one by one. For prices I would remove the 2LC and the query cache, and use an explicit application cache: short TTL, invalidation driven by change events that are captured at the database (so scripts are seen too), and an uncached, authoritative read at checkout. A cache hidden inside the ORM has no owner and no stated freshness guarantee; price needs both.

### Mechanism from first principles

There are three caches with different keys and different invalidation rules.

| Cache | Key | Value | Invalidated by |
|---|---|---|---|
| First-level (persistence context) | entity type + ID, per session | the managed object | end of session, `clear()`, `refresh()` |
| 2LC entity region | entity type + ID (+ tenant) | "disassembled" state: an array of column values, associations as foreign-key IDs | ORM update/delete of that ID; bulk HQL on the entity (whole region); explicit eviction; provider TTL |
| 2LC collection region | owner type + role + owner ID | the IDs of the elements only | ORM change to that collection; bulk HQL on the element entity |
| Query cache | SQL text + parameter values + pagination + filters | IDs (for entity results) or scalar tuples, plus the timestamp of caching | any ORM write to any table the query reads, tracked in the update-timestamps region |

Three consequences follow directly from the keys.

1. The entity region answers only lookups by primary key (`find`, navigating a to-one association, resolving IDs from a collection or query cache). `select p from Product p where p.sku = :sku` always goes to the database unless the query cache or a natural-ID cache is involved.
2. A hit is not free. The cached state is copied into a new entity instance for every session; with a clustered or remote provider the entry is also deserialised, and with a remote one there is a network round trip.
3. The collection and query caches hold IDs. If the entity region does not contain those IDs (evicted, expired, or the entity is not cacheable), each ID becomes a single-row `SELECT`. A cache "hit" can generate N queries.

What Hibernate knows about, per write path in this scenario:

```
Write path                              What Hibernate invalidates
--------------------------------------  -----------------------------------------------
session: product.setPrice(...) + flush  the one entity entry (per concurrency strategy)
                                        + update-timestamp for table PRODUCT
JPQL: update Product p set p.price=...  the ENTIRE Product entity region, collection
      where p.category = :c             regions that contain Product, + update-timestamp
native SQL through Hibernate            ALL regions (it cannot parse table names) unless
                                        query spaces are declared on the query
nightly psql/sqlplus script             nothing. Hibernate is not in the path.
another service writing the same table  nothing.
```

The stale-for-hours case is the last two rows. The entry stays until the provider expires it. If the region TTL is 6 hours and the script runs at 02:00, some pods serve the old price until 08:00; with no TTL, until the pod restarts.

The mass-eviction case is the second row. Hibernate schedules a bulk-operation cleanup that clears the region. Suppose 200,000 products and 30 pods. After the clear, every product read is a miss: at 3,000 price reads per second, the database receives 3,000 extra primary-key queries per second until the region is warm again, and with a replicated cache every put is also broadcast to 29 peers.

The query cache. Each cached result stores the time it was cached. The update-timestamps region stores, per table, the time of the last ORM write. A lookup compares the two:

```
lookup(query, params)
  1. get result entry from query region          (1 cache read, maybe remote)
  2. for each table in the query: get timestamp  (1+ cache reads; this region must be
     if table.lastUpdate > entry.cachedAt -> MISS  consistent across all 30 pods)
  3. HIT: for each of the N ids -> entity region get   (N cache reads)
          for each id not in the entity region -> SELECT ... WHERE id = ?   (up to N queries)
```

If any product is updated every 2 seconds anywhere in the fleet, every cached query over `product` has a useful life of at most 2 seconds, regardless of whether its own rows changed. The cache does puts (serialise, replicate) continuously and gets few hits. Worse, a hit on a 50-row page whose entities have since been evicted (the bulk update cleared the region) costs 50 single-row queries where the original query cost one. That is how "enabling the query cache to help" raised database load.

Clustering adds its own window. Invalidation or replication messages between pods are usually asynchronous; between the commit on pod A and the message arriving on pod B, B serves the old entry. The update-timestamps region is the one region that must not be stale or evicted early: if its entries expire before the query results do, stale query results are treated as valid.

### Diagnosis

1. Prove staleness is in the cache, not the data. Compare the row with what one pod returns:

```sql
SELECT id, price, updated_at FROM product WHERE id = 48211;
```

If the row is new and the API is old, and different pods give different answers for the same ID, it is a per-pod or asynchronously replicated cache.

2. Turn on Hibernate statistics on one pod (`spring.jpa.properties.hibernate.generate_statistics=true`) and read the `Statistics` object (`sessionFactory.getStatistics()`):

```java
Statistics s = sessionFactory.getStatistics();
s.getSecondLevelCacheHitCount();  s.getSecondLevelCacheMissCount();  s.getSecondLevelCachePutCount();
s.getQueryCacheHitCount();        s.getQueryCacheMissCount();        s.getQueryCachePutCount();
s.getUpdateTimestampsCacheHitCount(); s.getUpdateTimestampsCacheMissCount();
s.getPrepareStatementCount();
```

The query-cache signature of this incident: put count close to miss count, hit ratio under 10–20%, and prepared-statement count that rose after the query cache was enabled. Hibernate also ships a Micrometer binder (`hibernate-micrometer`) that exports these per region; check the meter names for your version rather than assuming them.

3. Correlate with the write paths. Mark the nightly script's finish time and the bulk JPQL job's run times on the dashboard. Expect: after the script, no change in cache metrics at all (that is the problem); after the bulk update, hit ratio drops to zero on all pods at once and primary-key `SELECT`s on `product` spike.

4. Log category `org.hibernate.cache` at `DEBUG` on one pod shows region clears and timestamp invalidations ("Invalidating space [product]" style messages; wording varies by version).

5. Inventory every writer of the table. `pg_stat_statements` filtered on `UPDATE product` shows statements by role and application name; anything not issued by this service's role is invisible to its cache.

### Fix

Immediate mitigation, in this order:

```properties
# 1. Stop the query cache: it is costing more than it saves.
spring.jpa.properties.hibernate.cache.use_query_cache=false
```

```java
// 2. After the nightly script and after any bulk job, evict explicitly (admin endpoint or job step).
Cache cache = entityManagerFactory.unwrap(SessionFactory.class).getCache();
cache.evictEntityData(Product.class);     // one region
cache.evictQueryRegions();                // if the query cache is still on anywhere
```

```java
// 3. Native SQL issued through Hibernate: declare what it touches so only that is invalidated.
entityManager.createNativeQuery("UPDATE product SET price = price * 1.02 WHERE category_id = :c")
    .setParameter("c", categoryId)
    .unwrap(org.hibernate.query.NativeQuery.class)
    .addSynchronizedEntityClass(Product.class)
    .executeUpdate();
```

Step 2 with a clustered region still depends on the provider propagating the eviction to all 30 pods; verify that with a test, do not assume it. Also set a region TTL of minutes, not hours, as an interim bound on staleness.

Durable fix: take price out of the ORM cache and give it an explicit read path.

```
 writers (app, bulk job, nightly script)
        |
        v
   PostgreSQL product_price (price, version, updated_at)
        |  change data capture (CDC) from the write-ahead log: sees EVERY writer
        v
   Kafka topic price-changed (key = productId, value = {version})
        |
        v  each pod consumes with its own group id (broadcast)
   +-------------------------------+
   | PriceCache (Caffeine, per pod)|  expireAfterWrite 60 s  = backstop
   | invalidate(productId)         |  refreshAfterWrite 20 s = background reload
   +-------------------------------+
        ^ display reads                     checkout: reads price from the primary,
                                            or validates a signed quote (id + version)
```

```java
@Entity
@Cacheable(false)                       // never in the 2LC
public class ProductPrice { @Id Long productId; BigDecimal amount; @Version long version; }

@Component
class PriceCache {
    private final LoadingCache<Long, PriceView> cache;

    PriceCache(PriceRepository repo) {
        this.cache = Caffeine.newBuilder()
            .maximumSize(300_000)
            .expireAfterWrite(Duration.ofSeconds(60))    // hard bound on staleness
            .refreshAfterWrite(Duration.ofSeconds(20))   // reload in the background, serve old meanwhile
            .recordStats()
            .build(id -> repo.findView(id));             // DTO projection, not an entity
    }
    PriceView get(long productId) { return cache.get(productId); }

    @KafkaListener(topics = "price-changed", groupId = "#{T(java.util.UUID).randomUUID().toString()}")
    void onChange(PriceChanged e) { cache.invalidate(e.productId()); }
}
```

Stated guarantee: display prices are at most about 2 s old when the event path is healthy and at most 60 s old when it is not; the price charged is always read uncached inside the order transaction (or the order carries a quote ID and version that is validated). Set `jakarta.persistence.sharedCache.mode=ENABLE_SELECTIVE` so that nothing is second-level cached unless an entity opts in with `@Cacheable`, and keep the 2LC only for true reference data (countries, currencies) with `READ_ONLY`.

Rollout: add the new cache behind a flag, compare its answers with the database in shadow mode for a day, switch reads, then remove `@Cache` from `Product` and delete the provider configuration.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep 2LC, evict after every out-of-band write | Smallest change | Every writer must remember; cluster-wide clear causes a reload spike; still no stated bound | Short-term mitigation only |
| 2LC with `READ_ONLY` for reference data | Cheap, safe, no invalidation problem | Only for data that never changes while the app runs | Countries, units, static lookups |
| Application cache with TTL only | Simple, bounded staleness (= TTL) | Stale for up to TTL after every change; short TTL means more load | Data where "a minute old" is acceptable and stated |
| Application cache + CDC invalidation + TTL backstop | Seconds of staleness, sees all writers, survives lost events | CDC pipeline to run; per-pod consumers | Prices, availability, entitlements |
| No cache, read replica or covering index | Always as fresh as replication | Database capacity must carry the read load | When the read is a primary-key lookup of a narrow row and volume is moderate |
| Force all writers through the service API | One invalidation path | Slow bulk loads; does not stop a future script | In addition to CDC, not instead of it |

### How the fix itself can fail

- Lost or delayed invalidation events (consumer lag, a pod that was partitioned). Guardrail: the 60 s TTL bounds it; alert on consumer lag and on `price-changed` age.
- Invalidate-then-reload races with replication: the pod reloads from a replica that has not applied the change and re-caches the old price. Guardrail: reload from the primary, or carry the version in the event and reject a loaded value whose version is lower.
- Removing the 2LC moves load to the database. Guardrail: measure the 2LC hit count first; that number is the extra queries per second to budget for, and the DTO projection must be an index-only or primary-key read.
- A bulk price change (200,000 rows) emits 200,000 events and empties every pod's cache at once. Guardrail: a "region changed" event type that triggers a rate-limited background reload instead of mass invalidation, plus jitter on refresh.
- Cold start: a new pod has an empty cache. Guardrail: loader concurrency limit and, for the top few thousand products, warm-up before readiness (see S12 for stampede control).
- Someone later adds `@Cacheable` to a mutable entity. Guardrail: `ENABLE_SELECTIVE` plus an architecture test that lists the allowed cacheable entities.

### Follow-ups

**1.** Entity level: the row's column values keyed by type and ID, with associations stored as IDs, not object graphs; it serves primary-key loads only and builds a fresh instance per session. Collection level: for one owner and one association, the list of element IDs; the elements themselves must be in their own entity region or each one is fetched by a separate query. Collections are not cached unless the association itself is annotated. Query level: keyed by the SQL string, bound parameter values, pagination and enabled filters; the value is the list of entity IDs (or the scalar values for projections) plus the caching timestamp. It is paired with the update-timestamps region that records the last ORM write per table. None of the three stores Java objects that are shared between sessions.

**2.** `READ_ONLY`: entries are never updated; an attempt to update the entity fails. No locking, cheapest, safe in a cluster. `NONSTRICT_READ_WRITE`: on update the entry is removed around the commit, with no lock, so a concurrent reader can load the old row from the database and put it back; a short stale window is accepted. `READ_WRITE`: before the update a soft lock is written into the cache entry; readers that find a lock go to the database and do not populate; after commit the lock is released and the new state becomes visible, with timestamps preventing a session from reading an entry newer than its own start. It gives read-committed behaviour without XA, and in a cluster needs a provider that implements the locks correctly. `TRANSACTIONAL`: the cache takes part in a JTA/XA transaction with the database; only for transactional providers and at the cost of two-phase commit. None of the four does anything about writes that bypass Hibernate.

**3.** Invalidation is driven by Hibernate's own action queue. Out-of-band SQL never enters it, so the entry stays: staleness. Bulk HQL/JPQL enters it but is a set-based statement; Hibernate does not know which IDs matched and does not want to run a `SELECT` to find out, so it clears the whole entity region and dependent collection regions and bumps the table timestamp: mass eviction. Native SQL through Hibernate is opaque even at table level, so without declared query spaces every region is cleared. Bulk statements also leave already-loaded entities in open persistence contexts unchanged, so a session can flush an old value back later unless the entity is versioned.

**4.** Three reasons. Invalidation is per table, not per row, so on a table with steady writes the entries are short-lived and the cache does mostly puts. Each lookup needs extra cache reads (result entry, timestamps, each entity), which on a clustered provider are remote or replicated. And a hit yields IDs; when the entity entries are missing, a hit turns one query into N primary-key queries. The parameter space is also large (every filter and page is a key), which costs memory and replication traffic for entries that will never be read again. The query cache is appropriate only for queries over tables that almost never change, with few distinct parameter sets.

**5.** A dedicated price read path: a DTO projection of the price row, cached per pod (Caffeine) or in Redis, with a short TTL as backstop and invalidation from database-captured change events so that scripts and other services are covered; a version on the price row carried in events and in quotes; and an uncached read or version check in the transaction that charges money. Bulk repricing goes through a job that emits a single coarse event and warms the cache gradually. The nightly script either becomes that job or stays, because CDC sees it either way.

### What a weak answer misses

- That the entity region is only consulted for primary-key loads, so much of the price traffic never benefited from it.
- That a bulk JPQL update is "correct" from Hibernate's point of view and still harmful: whole-region eviction on 30 pods at once.
- That the query cache returns IDs and is invalidated per table, which is why it added load.
- That clustered cache propagation is usually asynchronous, so even ORM writes have a cross-pod stale window.
- Any stated freshness bound. "We evict on update" is not a guarantee; "at most 60 s, normally 2 s, never at checkout" is.

Related: S12 (stampede, eviction races), S09 (persistence-context cost), S07 (N+1 produced by ID-only caches), D37 (cache becoming system of record), D15 (replica staleness on reload).

---

## S12 — The cache expired and the database fell over

### The 60-second answer

Three separate defects. The stampede: a hot key with a fixed TTL expires and every concurrent request recomputes it; the fix is to make sure at most one caller per key loads (single-flight), to stop hot keys from ever being absent (serve stale and refresh in the background), and to add jitter so keys do not expire together. `@Cacheable(sync = true)` gives single-flight only inside one JVM, so with 40 pods it turns 4,000 queries into at most 40, which is usually enough. The eviction bug: Spring cache annotations are applied by a proxy around the bean, and a call from one method to another on `this` never passes through the proxy. The staleness race: a reader that missed can write an old value into the cache after a writer has evicted; evicting after commit narrows it, and a version check or a delayed second delete closes it, with the TTL as the final bound. Lastly, the cache must fail soft: short Redis timeouts, errors treated as misses, and a limit on how many loads may reach the database when the cache is cold or down.

### Mechanism from first principles

The stampede is arithmetic. The query takes 800 ms; during those 800 ms nobody has repopulated the key, so every request that arrives also misses.

```
10:00:00.000  key "home" expires
10:00:00.001  req 1 MISS -> query starts (800 ms alone)
10:00:00.002  req 2 MISS -> query starts
   ...        4,000 requests in flight, all MISS
```

Work created: 4,000 × 0.8 s = 3,200 query-seconds. If the database runs about 32 of these well in parallel, draining takes 3,200 ÷ 32 = 100 s in the ideal case, and it is not ideal: each pod's pool admits only its `maximumPoolSize`, the rest queue for a connection, the queries slow each other down past 800 ms, clients time out and retry, and new arrivals keep missing because nothing has been cached yet. The first query to finish ends the miss storm for that key, but the 3,999 redundant queries already running are not cancelled. That is "latency stays high for minutes". With single-flight the same event costs one query (or one per pod).

What `sync = true` does: instead of `get` then `put`, the interceptor calls `Cache.get(key, valueLoader)`, and the cache implementation must guarantee that the loader runs once for concurrent callers in that JVM. Caffeine does this per key. For Redis it is an in-process lock inside Spring Data Redis's `RedisCache`, not a Redis lock; in the versions I have read it is one lock per cache instance rather than per key, so loads for different keys of the same cache also serialise within a pod. Verify for your version before relying on it for a cache with many keys and slow loaders. The annotation also has documented restrictions with `sync`: one cache name only, no `unless`, and no other cache operation on the same method.

Self-invocation. `@EnableCaching` registers an advisor; the container wraps the bean in a proxy (JDK dynamic proxy or CGLIB subclass). Advice runs only when the call enters through the proxy.

```
controller -> [proxy: CacheInterceptor] -> CatalogService.update()      advice runs
                                                |
                                                +-- this.evictHome()     plain Java call on the target:
                                                                         no proxy, @CacheEvict ignored
```

The fill/update race. Cache-aside is two independent non-atomic sequences:

```
Reader R (missed at t0)                 Writer W
t0  GET home -> miss
t1  SELECT ... -> sees v1
                                        t2  UPDATE ... v2; COMMIT
                                        t3  DEL home            (evict after commit)
t4  SET home = v1  (TTL 10 min)
=> v1 is served for up to 10 minutes although v2 committed before the SET
```

Evicting before commit is worse: a reader between the eviction and the commit reads v1 (v2 is not yet visible) and caches it, with a window as long as the rest of the transaction. Evicting after commit reduces the window to "a read that started before the commit and finished after the delete", which for an 800 ms query is not small.

### Diagnosis

1. Confirm the stampede from the cache side. Spring Boot exposes `cache.gets` with a `result` tag (`hit`/`miss`) for supported caches (for Redis, `spring.cache.redis.enable-statistics=true`). Expect a miss spike at exactly 10:00:00 and nothing similar at other times. In Redis: `redis-cli INFO stats | egrep 'keyspace_(hits|misses)|expired_keys'` sampled each second.

2. Confirm it from the database side. Many sessions running the same statement with nearly the same start time:

```sql
SELECT count(*), min(query_start), max(query_start), left(query, 80) AS q
FROM pg_stat_activity
WHERE state = 'active'
GROUP BY q ORDER BY count(*) DESC LIMIT 5;
```

One row with a count equal to the sum of the pools and `query_start` values within a second of each other is the stampede.

3. Pool view: `hikaricp.connections.pending` jumps from 0 to hundreds per pod at the same second; `hikaricp.connections.timeout` increments 30 s later (default `connectionTimeout`).

4. Eviction bug: enable `logging.level.org.springframework.cache=TRACE`. A working eviction logs the cache operation for the method; the self-invoked one logs nothing. A stack trace taken inside the method shows no `CacheInterceptor` / `CglibAopProxy` frames between caller and callee.

5. Staleness race: log `(key, version or updated_at)` on every cache put and every evict with millisecond timestamps. The race shows as a put of an older version after the evict of a newer one.

6. Redis health: `redis-cli --latency`, `SLOWLOG GET 20`, and the client's command timeout. Lettuce's default command timeout is 60 s; if `spring.data.redis.timeout` is not set, a slow Redis holds request threads for up to a minute per call.

### Fix

Immediate mitigation: put `sync = true` on the hot method and add a scheduled refresher for the handful of known-hot keys so they are overwritten before they expire.

```java
@Cacheable(cacheNames = "homePage", key = "'home'", sync = true)
public HomePage loadHome() { return repository.buildHomePage(); }   // 800 ms

@Scheduled(fixedDelay = 240_000)                 // every 4 min, well inside the 10 min TTL
void refreshHome() {                             // runs on every pod; make it leader-only or accept N queries
    cacheManager.getCache("homePage").put("home", repository.buildHomePage());
}
```

Durable fix, part 1: two tiers with stale-while-revalidate. A small in-process Caffeine tier absorbs the request rate and refreshes in the background; Redis shares results between pods; a distributed lock keeps the fleet to one loader.

```java
@Bean
LoadingCache<String, HomePage> homeL1(HomeLoader loader, Executor cacheRefreshExecutor) {
    return Caffeine.newBuilder()
        .maximumSize(1_000)
        .refreshAfterWrite(Duration.ofSeconds(30))   // after 30 s: return old value, reload asynchronously
        .expireAfterWrite(Duration.ofMinutes(10))    // hard limit if refresh keeps failing
        .executor(cacheRefreshExecutor)              // bounded pool, not the common pool
        .build(loader::load);                        // per-key single-flight inside the JVM
}

@Component
class HomeLoader {
    HomePage load(String key) {
        HomePage cached = redis.get(key);                         // L2
        if (cached != null) return cached;
        String token = UUID.randomUUID().toString();
        boolean leader = Boolean.TRUE.equals(redisTemplate.opsForValue()
            .setIfAbsent("lock:" + key, token, Duration.ofSeconds(5)));      // SET NX PX
        if (!leader) {                                            // someone else is loading
            sleepQuietly(50 + ThreadLocalRandom.current().nextInt(100));
            cached = redis.get(key);
            if (cached != null) return cached;                    // else fall through and load: bounded by the limiter
        }
        try {
            HomePage fresh = dbLimiter.call(() -> repository.buildHomePage());   // global cap on concurrent loads
            redis.set(key, fresh, jittered(Duration.ofMinutes(10)));
            return fresh;
        } finally { releaseIfOwner("lock:" + key, token); }       // compare-and-delete in a Lua script
    }
    static Duration jittered(Duration base) {                     // +/- 10%
        long ms = base.toMillis();
        return Duration.ofMillis(ms + ThreadLocalRandom.current().nextLong(-ms / 10, ms / 10));
    }
}
```

If you stay on the annotation model, jitter can be applied in the cache configuration (Spring Data Redis 3.2+ accepts a TTL function):

```java
@Bean
RedisCacheManager cacheManager(RedisConnectionFactory cf) {
    RedisCacheConfiguration cfg = RedisCacheConfiguration.defaultCacheConfig()
        .entryTtl((key, value) -> HomeLoader.jittered(Duration.ofMinutes(10)))
        .disableCachingNullValues();
    return RedisCacheManager.builder(cf).cacheDefaults(cfg)
        .transactionAware()            // puts and evicts are deferred to after-commit of the Spring transaction
        .build();
}
```

Part 2: the self-invocation. Move the annotated method to another bean, or do the eviction explicitly. Do not solve it with `AopContext.currentProxy()`.

```java
@Service
class CatalogService {
    private final ApplicationEventPublisher events;

    @Transactional
    public void updateProduct(UpdateProduct cmd) {
        Product p = repo.findById(cmd.id()).orElseThrow();
        p.apply(cmd);
        events.publishEvent(new CatalogChanged(p.getId(), p.getVersion() + 1));
    }
}

@Component
class CatalogCacheInvalidator {                  // separate bean: no proxy question, and runs after commit
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void on(CatalogChanged e) {
        evict(e);                                                  // delete now
        scheduler.schedule(() -> evict(e), 1, TimeUnit.SECONDS);   // delayed second delete: > p99 of the loader
    }
}
```

Part 3: close the race properly where it matters, with a version. The cached value carries the row version; a writer leaves a short-lived tombstone with the new version instead of deleting, and a fill is accepted only if its version is not older.

```lua
-- KEYS[1] = key   ARGV[1] = version   ARGV[2] = payload ('' for tombstone)   ARGV[3] = ttl in ms
local cur = redis.call('HGET', KEYS[1], 'v')
if cur and tonumber(cur) > tonumber(ARGV[1]) then return 0 end      -- older fill loses
redis.call('HSET', KEYS[1], 'v', ARGV[1], 'd', ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
```

Readers treat an empty payload as a miss. The tombstone TTL only needs to outlive the slowest in-flight read (a few seconds).

Part 4: degrade when Redis is slow or down.

```properties
spring.data.redis.timeout=100ms
spring.data.redis.connect-timeout=200ms
```

```java
@Configuration
class CacheFailSoft implements CachingConfigurer {
    @Override public CacheErrorHandler errorHandler() {
        return new LoggingCacheErrorHandler();    // get/put/evict errors are logged, the method still runs
    }
}
```

and wrap Redis access in a circuit breaker so that a slow Redis costs one timeout, not 100 ms on every request.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `@Cacheable(sync = true)` | One loader per key per JVM, one line | Still N loads for N pods; callers block for the load; restrictions on the annotation | First step; enough when pods × query cost is tolerable |
| Distributed lock around the load | One loader fleet-wide | Lock expiry versus load time; waiters need a policy (wait, stale, or fail) | Very expensive loads, many pods |
| Stale-while-revalidate (soft TTL) | No caller ever waits on a hot key; no stampede | Serves data older than the nominal TTL; needs a hard limit | Read-heavy pages where seconds of staleness are fine |
| Scheduled refresh-ahead | Deterministic, simple for a known key set | Does not cover the long tail; refreshes keys nobody reads | Home page, top categories |
| Probabilistic early expiry | No coordination, spreads recomputation | Some redundant loads; harder to reason about | Many medium-hot keys in a shared cache |
| TTL jitter | Prevents synchronised expiry of many keys | Does nothing for a single hot key | Always, alongside one of the above |
| Evict after commit + delayed second delete | Simple, shrinks the stale window to about a second | Not a proof; delay is a guess | Default for most data |
| Versioned put with tombstone | Closes the race | Version must exist on the row; custom cache code instead of annotations | Data where stale-after-update is a defect |

### How the fix itself can fail

- The lock holder dies or is slower than the lock TTL: a second loader starts. Acceptable; the limiter caps it. Never release a lock you do not own (compare token, then delete, atomically).
- Background refresh fails repeatedly and the old value is served until the hard expiry, then the key is absent and the stampede returns. Guardrail: alert on refresh failures and on value age; the global loader limit still applies.
- After-commit eviction is not transactional: the pod can crash or Redis can be down between commit and delete. Guardrail: TTL as backstop; for data that must not be stale, drive invalidation from an outbox or CDC (D27) so it is retried.
- `transactionAware()` defers puts and evicts to commit; a read later in the same transaction still sees the old cache entry. Know this before depending on read-your-own-write through the cache.
- Swallowing cache errors sends 100% of traffic to the database when Redis is down. Guardrail: a concurrency limit on loaders sized to what the database can take, and shedding (503 with `Retry-After`) above it. A cache you cannot run without is a tier, and must be capacity-planned as one.
- Whether the error handler covers the synchronised `get(key, loader)` path has varied; test `sync = true` together with a Redis outage for your version.
- The in-process tier multiplies staleness: L1 age + L2 age. State the sum.

### Follow-ups

**1.** Options: single-flight per key in the JVM; a distributed lock so one process in the fleet loads; stale-while-revalidate, where the value carries a soft expiry and the first caller after it triggers an asynchronous reload while everyone gets the old value; refresh-ahead on a schedule for known keys; probabilistic early recomputation, where each reader recomputes with a probability that rises as expiry approaches; and jittered TTLs so unrelated keys do not expire in the same second. `sync = true` covers the first only: one JVM, and only if the cache provider implements `get(key, loader)` atomically. It does not coordinate pods, does not serve stale data, and blocks callers for the load duration. With 40 pods the worst case is 40 concurrent 800 ms queries, which is a 100-fold improvement and normally sufficient when combined with refresh-ahead for the home page.

**2.** The annotation is metadata; behaviour comes from an interceptor in a proxy that wraps the bean. Other beans hold a reference to the proxy, so their calls are intercepted. Inside the class, `evictHome()` is `this.evictHome()`, and `this` is the raw target object, so the call is an ordinary virtual call with no interceptor. The same applies to `@Transactional`, `@Async`, `@Retryable` and method security (S18). Fixes in order of preference: move the method to a collaborator; call `CacheManager` directly; switch to AspectJ weaving (`@EnableCaching(mode = AdviceMode.ASPECTJ)`), which weaves the advice into the bytecode. Self-injection and `AopContext.currentProxy()` work but hide the dependency on proxy mechanics.

**3.** Reader misses, reads the old row, is delayed (slow query, garbage-collection pause, network); writer commits the new row and evicts; reader then writes the old value with a full TTL. The cache now disagrees with the database until the TTL ends or the next write. The mirror race with two writers and update-on-write: A commits v2, B commits v3, B's cache write lands before A's, and the cache ends on v2. Both come from the cache write not being ordered with the database commit.

**4.** Evict by default. Deletes are idempotent and commute; two writers evicting in any order leave the key absent. Updating the cache (`@CachePut`) saves one miss but is only safe if writes are ordered by a version. Timing: after commit. Evicting inside the transaction exposes a window as long as the remainder of the transaction, and if the transaction rolls back you evicted for nothing. After-commit costs atomicity, so pair it with a TTL and, where staleness is a defect, a retried invalidation (outbox/CDC) or versioned puts.

**5.** Slow is worse than down. With a 60 s default command timeout, request threads pile up on Redis calls and the service stops although the database is healthy. Set a command timeout around 50–100 ms, treat errors as misses, and put a circuit breaker in front so that after a few failures the cache is skipped for a period. Then the database sees uncached load: limit concurrent loaders per pod, keep a small in-process cache so the hottest keys survive, and shed beyond the limit. On recovery Redis is empty and every key misses at once, which is the stampede again at fleet scale; the same single-flight and limiter protect it, and ramping traffic helps.

### What a weak answer misses

- That `sync = true` is per JVM and, for Redis, an in-process lock, not a distributed one.
- That the stampede persists after the first query finishes because redundant queries are not cancelled and requests queue behind the pool.
- That evict-after-commit narrows the race but does not close it.
- The 60 s default Redis command timeout, and that "treat errors as a miss" needs a load limit behind it.
- That update-on-write can order cache writes differently from commits.

Related: S11 (ORM cache blind spots), S18 (proxy mechanics), S21 (after-commit listeners lose work on crash), S34 (breaker and fallback composition), J26 (loader inside `computeIfAbsent`), D27 (outbox), D37 (Redis as more than a cache).

---

## S13 — `OptimisticLockingFailureException` at 400 per minute

### The 60-second answer

Optimistic locking detects a conflict at write time and makes one of the two transactions fail; it is the right tool when conflicts are rare and when the loser can sensibly redo or merge, such as a human editing a record. It is the wrong tool for a hot inventory row written by three automated flows, because the probability of a conflict rises with the write rate times the length of the read-modify-write window, and every failure is a wasted transaction plus a retry that conflicts again. So two fixes. For the hot path, stop doing read-modify-write in the application: use an atomic conditional `UPDATE` (`SET available = available - :n WHERE ... AND available >= :n`) or a reservation row, so that concurrent writers queue for microseconds on the row lock instead of failing. For the edit path that lost an update, the version check must compare against the version the client saw, not one loaded a millisecond earlier: return the version as an `ETag`, require `If-Match`, and answer 412 on mismatch. Where optimistic locking stays, retry the whole transaction from outside it, a bounded number of times with jittered backoff.

### Mechanism from first principles

With `@Version`, Hibernate remembers the version it loaded and writes:

```sql
UPDATE inventory
SET    available = ?, version = ?        -- new version = loaded + 1
WHERE  id = ? AND version = ?            -- loaded version
```

The database takes the row lock, evaluates the predicate against the latest committed row, and reports the number of rows updated. One row: success. Zero rows: someone else changed (or deleted) the row since this transaction read it. Hibernate throws `StaleObjectStateException` ("Row was updated or deleted by another transaction (or unsaved-value mapping was incorrect)"), the JPA layer surfaces `OptimisticLockException`, and Spring translates it to `ObjectOptimisticLockingFailureException`, a subclass of `OptimisticLockingFailureException`. With JDBC batching the form is `StaleStateException: Batch update returned unexpected row count`. The transaction is now rollback-only and its persistence context holds stale state.

Timeline of a conflict:

```
T1 (checkout)                         T2 (returns)
SELECT ... -> available=10, v=7
                                      SELECT ... -> available=10, v=7
available = 9                         available = 11
UPDATE ... SET available=9, v=8
  WHERE id=1 AND v=7   -> 1 row
COMMIT
                                      UPDATE ... SET available=11, v=8
                                        WHERE id=1 AND v=7   -> 0 rows -> exception
```

Why 400 per minute is expected, not a bug. Let the window between a transaction's `SELECT` and its `UPDATE` be W, and let other writes to the same row arrive at rate λ. The chance that at least one lands inside the window is 1 − e^(−λW). For a popular item with 20 writes/s and a 50 ms window (the transaction also does other work), that is 1 − e^(−1) ≈ 63%. A retry faces the same odds, so the expected number of attempts is 1 ÷ 0.37 ≈ 2.7, each one a full transaction with its own queries. Retrying therefore raises λ and makes the conflict rate worse. A stock-sync job that rewrites every row conflicts with whatever is in flight on each row it touches.

Why the "fix" lost an update. The handler loads the entity now (version 9), copies the request's fields over it and saves. The `UPDATE ... WHERE version = 9` succeeds, because 9 is the current version. But the user's form was filled from version 7; versions 8 and 9 (someone else's changes) are overwritten by the copied fields. The check protected a window of a few milliseconds inside the request and ignored the user's think time of minutes. There is a further trap: assigning the client's version to the `version` field of a managed entity does not help, because Hibernate takes the version for the `WHERE` clause from the state it loaded, not from the current value of the field. The comparison has to be explicit, or the client's state has to be merged as a detached instance.

The atomic alternative does not have a window in the application at all:

```sql
UPDATE inventory SET available = available - 2, version = version + 1
WHERE  sku = 'A-1' AND available >= 2;
```

Two concurrent statements serialise on the row lock. Under READ COMMITTED in PostgreSQL the second one waits, then re-evaluates its `WHERE` against the newly committed row, and either decrements or updates zero rows (out of stock). No one fails because of interleaving; "zero rows" now means a business outcome.

### Diagnosis

1. Count failures by endpoint, by writer and by SKU. A counter on `ObjectOptimisticLockingFailureException` tagged with the use case, plus the SKU in the log line. Expect a steep skew: a handful of SKUs produce most of the 400/min, and failures cluster when the stock-sync job runs.

2. Measure the window. Trace spans or timestamps for "entity loaded" and "flush" per use case. A checkout that loads inventory, calls pricing, then decrements has a window of hundreds of milliseconds; that is the first thing to shrink.

3. Database view. `pg_stat_statements` for the inventory `UPDATE`: `calls` versus `rows`. With optimistic failures, rows < calls; the gap is the conflict count.

```sql
SELECT calls, rows, calls - rows AS zero_row_updates, mean_exec_time, left(query, 70)
FROM pg_stat_statements WHERE query ILIKE 'update inventory%' ORDER BY calls DESC;
```

4. Check for retry amplification: number of attempts per request (a retry counter), and whether retries are immediate.

5. For the lost update, reproduce with two browser sessions: open the same record in both, save A, then save B. If B succeeds with 200 and A's change is gone, the API does not carry the version. Check whether the request DTO has a version field and whether the handler compares it.

### Fix

Immediate mitigation: bounded retry around the whole transaction, with backoff and jitter, so users stop seeing errors while the hot path is redesigned. The retry must be outside the transactional proxy, because the exception is usually raised at flush or commit, after the method body has finished; a `try/catch` inside the `@Transactional` method never sees it, and the transaction and persistence context are unusable afterwards anyway.

```java
// Spring Framework 7: retry support is in core (org.springframework.resilience), enabled with @EnableResilientMethods.
@Service
class StockAdjustmentFacade {                       // NOT transactional
    private final StockAdjustmentService tx;

    @Retryable(includes = OptimisticLockingFailureException.class,
               maxRetries = 3, delay = 20, jitter = 20, multiplier = 2, maxDelay = 200)
    public void adjust(AdjustStock cmd) { tx.adjust(cmd); }     // each attempt: new transaction, new persistence context
}

@Service
class StockAdjustmentService {
    @Transactional
    public void adjust(AdjustStock cmd) {
        Inventory inv = repo.findBySku(cmd.sku()).orElseThrow();
        inv.adjust(cmd.delta());                                // re-reads and re-decides on every attempt
    }
}
```

On Spring Framework 6 and earlier use Spring Retry (`@EnableRetry`, `org.springframework.retry.annotation.Retryable` with `retryFor`, `maxAttempts` and `@Backoff(delay, multiplier, maxDelay, random = true)`). Keeping retry and transaction in two beans makes the nesting explicit; if both annotations sit on one method the result depends on advisor order, which you would then have to configure and test.

Durable fix 1: hot writes become atomic statements.

```java
public interface InventoryRepository extends JpaRepository<Inventory, Long> {

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
           update Inventory i
              set i.reserved = i.reserved + :qty, i.version = i.version + 1
            where i.sku = :sku and i.onHand - i.reserved >= :qty
           """)
    int reserve(@Param("sku") String sku, @Param("qty") int qty);
}

@Transactional
public Reservation reserve(String sku, int qty, UUID orderId) {
    if (inventory.reserve(sku, qty) == 0) throw new OutOfStockException(sku);
    return reservations.save(new Reservation(orderId, sku, qty, Instant.now().plus(15, MINUTES)));  // unique (order_id, sku)
}
```

Durable fix 2: separate the columns by writer so the flows stop overwriting each other. The stock-sync job owns `on_hand` and writes it with its own statement; checkout and returns own `reserved`; availability is derived (`on_hand - reserved`). The sync job sends absolute `on_hand` with a source timestamp and the statement ignores older data:

```sql
UPDATE inventory SET on_hand = :onHand, synced_at = :asOf, version = version + 1
WHERE  sku = :sku AND synced_at < :asOf;
```

Durable fix 3: the edit endpoint carries the version end to end.

```java
@GetMapping("/inventory/{id}")
ResponseEntity<InventoryDto> get(@PathVariable long id) {
    Inventory inv = service.get(id);
    return ResponseEntity.ok().eTag("\"" + inv.getVersion() + "\"").body(InventoryDto.from(inv));
}

@PutMapping("/inventory/{id}")
ResponseEntity<InventoryDto> put(@PathVariable long id,
                                 @RequestHeader(value = HttpHeaders.IF_MATCH, required = false) String ifMatch,
                                 @RequestBody @Valid InventoryUpdate body) {
    if (ifMatch == null) return ResponseEntity.status(HttpStatus.PRECONDITION_REQUIRED).build();   // 428
    long expected = Long.parseLong(ifMatch.replace("\"", ""));
    Inventory inv = service.update(id, expected, body);
    return ResponseEntity.ok().eTag("\"" + inv.getVersion() + "\"").body(InventoryDto.from(inv));
}

@Transactional
public Inventory update(long id, long expectedVersion, InventoryUpdate body) {
    Inventory inv = repo.findById(id).orElseThrow();
    if (inv.getVersion() != expectedVersion)                       // explicit: the client's version, not ours
        throw new PreconditionFailedException(id, inv.getVersion());   // mapped to 412
    inv.applyEdit(body);                                           // @Version still guards the last few ms
    return repo.saveAndFlush(inv);                                 // flush so the returned version is the new one
}
```

No automatic retry on this path: the conflict is with a human's stale view, and only the human (or a merge rule) can resolve it.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Optimistic (`@Version`) + retry | No locks held across think time; detects lost updates | Failed work under contention; retries amplify load | Low contention; human edits; aggregates updated a few times a minute |
| Atomic conditional `UPDATE` | No application-level window; conflicts become short waits | Logic must be expressible in one statement; bypasses entity lifecycle (listeners, managed state) | Counters, balances, stock decrements |
| Pessimistic (`SELECT ... FOR UPDATE`) | Read, decide in code, write, with no conflict failure | Lock held for the whole transaction; waiters hold connections; deadlocks if ordering differs | Moderate contention with decision logic that cannot be one statement |
| Reservation rows (insert-only) | Inserts do not contend on one row; natural audit and expiry | Availability becomes an aggregate or needs a maintained counter | Checkout holds with timeouts |
| Single writer per key (partitioned queue) | No concurrency on the row at all; batching possible | Asynchronous result; ordering and backlog to manage | Flash sales, very hot SKUs |
| Counter in Redis with database reconciliation | Highest throughput | Two stores to keep consistent; durability depends on Redis configuration | Extreme peaks with accepted reconciliation |

### How the fix itself can fail

- Retrying something that is not idempotent: if the transaction also publishes an event or calls another service before failing, the retry repeats it. Guardrail: side effects only after commit (S21), or idempotency keys.
- Retry storms: three retries on a row with 60% conflict probability triple the write rate. Guardrail: low retry count, exponential backoff with jitter, a retry budget metric, and moving that path to an atomic update when the retry rate exceeds a few percent.
- `@Modifying` bulk statements bypass the persistence context. Entities already loaded in the session are stale; `clearAutomatically` detaches everything, which surprises code that still holds references. Keep these statements in short dedicated transactions.
- Forgetting `version = version + 1` in the atomic statement lets an entity-based editor overwrite the row without noticing.
- Pessimistic locks without a timeout: a stuck holder blocks everyone. Guardrail: `SET LOCAL lock_timeout`, consistent lock ordering (J32, D11).
- Reservations that never expire leak stock. Guardrail: expiry sweeper and a reconciliation job comparing `reserved` with the sum of live reservations.
- 412 handling: clients that blindly re-GET and re-PUT recreate the lost update. The conflict response should include the current representation so the client can merge or ask the user.

### Follow-ups

**1.** The `UPDATE` (and `DELETE`) carries `AND version = ?` with the version read earlier and sets `version` to the next value. The database serialises writers on the row lock, so exactly one of two concurrent statements with the same expected version matches; the other matches zero rows. Hibernate inspects the update count and throws. It is a compare-and-set implemented with the row as the register. Nothing is locked between the read and the write, which is the whole point and the whole limitation.

**2.** The unit of retry is the whole business transaction: begin, read fresh state, decide again, write, commit. After the failure the transaction is rollback-only and the entities in the persistence context are stale, so "reload and save again" inside the same transaction is wrong. Put the retry in a caller that is outside the `@Transactional` boundary (a facade bean, or `RetryTemplate` around `TransactionTemplate`), since the exception often surfaces at commit. Bound it (three attempts), back off with jitter, make everything inside repeatable, and return a clear error (409 or 503 with `Retry-After`) when attempts are exhausted. Do not retry conflicts that represent a human's stale view.

**3.** It compared the row with itself. Loading fresh and copying fields means the `WHERE version = ?` uses the version from a millisecond ago, so it always matches, and every field in the request overwrites whatever others changed since the client read the record. The version must travel: return it with the representation (an `ETag` header is the standard place, a body field also works), require it on the write (`If-Match`; 428 if absent), compare it explicitly with the loaded entity's version, and return 412 on mismatch. Setting the version field on the managed entity is not a substitute, because Hibernate uses the loaded version for the check. See S39 for the HTTP side in full.

**4.** Atomic updates when the change is a function of the current value and a guard (`x = x - n where x >= n`): there is nothing to decide in the application, so do not create a window. Pessimistic locking when you must read, run logic and write, and the conflict rate makes optimistic failures expensive; as a rule of thumb, once more than a few percent of transactions on a row fail, or retries are a visible share of load. Keep pessimistic transactions short, never hold the lock across a remote call (S17), set a lock timeout and lock in a fixed order. Stay optimistic for user edits, where the lock would otherwise be held for minutes.

**5.** Remove the single contended row. Options, in increasing effort: an atomic decrement (often enough up to thousands per second on one row); insert-only reservations with a periodically folded counter; splitting the stock into K sub-rows (buckets) and decrementing a random bucket with stock, falling back to others, which spreads lock contention K ways; a single writer per SKU consuming a partitioned queue and applying decrements in batches with one commit per batch; or an in-memory counter (Redis `DECRBY` guarded by a script) with asynchronous, idempotent persistence and reconciliation. The choice depends on whether the answer must be synchronous and how much oversell or undersell is tolerable during failures.

### What a weak answer misses

- The arithmetic: conflict probability grows with rate × window, and retries feed the rate.
- That the exception appears at flush/commit, so the retry cannot live inside the transactional method.
- That "load fresh and copy" always passes the version check, and that setting the version on a managed entity is ignored.
- That three writers with different intents (delta, delta, absolute) should not share one column.
- That an atomic `UPDATE` must still bump the version if other code relies on it.

Related: S39 (ETag and conditional requests), S18 (transaction boundaries and proxies), S17 (never hold locks across remote calls), D08, D09 (lost updates and isolation), D10 (retrying serialisation failures), D11 (deadlocks), J32 (lock ordering).

---

## S14 — The entity that serialised half the database

### The 60-second answer

All three symptoms come from treating a JPA entity as a plain data object. Jackson serialises by calling every getter; on an entity, getters of lazy associations are database queries, and with open-session-in-view (OSIV) left on they succeed, so serialising one `Customer` walks orders, lines, products and everything reachable: 9,000 queries and 40 MB. A bidirectional association gives that walk a cycle, and Lombok's `@Data` adds its own cycles because the generated `toString` and `hashCode` call each other across the relation: that is the `StackOverflowError`. `@Data` also builds `hashCode` from all fields including the generated ID, which is null before persist and set afterwards, so an entity put in a `HashSet` before saving is afterwards in the wrong bucket and cannot be found. The rules: entities never cross the service boundary, in either direction; controllers accept and return DTOs built inside the transaction; entity identity is defined deliberately (immutable business key, or ID with a hash code that does not change); no `@Data` on entities; and an architecture test enforces the boundary. Annotations such as `@JsonIgnore` and `@JsonManagedReference` are patches for one path, not a fix.

### Mechanism from first principles

A lazy association is a placeholder. A to-one is a runtime-generated subclass (proxy) holding only the ID; a to-many is a Hibernate collection wrapper (`PersistentBag`, `PersistentSet`). Touching anything other than the proxy's ID, or iterating the collection, asks the session to load it.

What Jackson does with `Customer`:

```
serialize(customer)
  getName()                         field
  getOrders()                       PersistentBag -> iterate -> SELECT orders WHERE customer_id=?     1 query
    for each of 300 orders:
      getLines()                    SELECT lines WHERE order_id=?                                      300 queries
        for each line: getProduct() proxy -> SELECT product WHERE id=?                                 ~3,000 queries
          getCategory(), getSupplier(), getReviews() ...                                               thousands more
      getCustomer()                 back-reference -> serialize(customer) again -> cycle
```

Whether the queries run depends on whether a session is still open when the response is written. `spring.jpa.open-in-view` defaults to `true`, which keeps the persistence context open until the response has been rendered (S08), so every getter works and the graph is traversed to its transitive closure. With it off, the first uninitialised collection throws `LazyInitializationException` ("could not initialize proxy - no Session"), and an uninitialised to-one proxy typically fails with Jackson's "No serializer found for class org.hibernate.proxy.pojo.bytebuddy.ByteBuddyInterceptor". Failing is the better behaviour: it is cheap and visible.

The stack overflow has two possible sources, and the stack trace tells which.

```
Jackson cycle:                         Lombok cycle:
BeanSerializer.serialize(Customer)     Customer.hashCode()
 CollectionSerializer (orders)          PersistentBag.hashCode()      (also loads the collection)
  BeanSerializer.serialize(Order)        Order.hashCode()
   BeanSerializer.serialize(Customer)     Customer.hashCode()
    ...                                    ...
```

Jackson usually reports its own cycle as a `JsonMappingException` mentioning infinite recursion, and recent versions stop at a maximum nesting depth instead. A raw `StackOverflowError` with `hashCode`, `equals` or `toString` frames alternating between two entity classes is `@Data`: adding an `Order` to a `HashSet`, logging an entity, or a debugger rendering it is enough to trigger it.

The lost set element is how hash tables work:

```
Order o = new Order();            id = null
set.add(o);                       bucket = hash(fields with id=null)  -> bucket 3
repo.save(o);                     id = 9731 (assigned at persist/flush)
set.contains(o)                   looks in bucket = hash(fields with id=9731) -> bucket 11 -> false
set.remove(o)                     false; the element is still in bucket 3, unreachable by lookup
```

Any mutable field in `hashCode` has the same effect; `@Data` includes all of them. Including a lazy collection in `equals`/`hashCode` additionally loads it, turning a `Set.add` into a query. And equality over all fields makes two loads of the same row in different sessions unequal as soon as one field differs, and makes a proxy and its target hard to compare correctly.

### Diagnosis

1. Size and query count per request. Access log response size; Hibernate's session metrics with `hibernate.generate_statistics=true` log, per session, the number of JDBC statements prepared and executed. A GET that reports thousands of statements and a multi-megabyte body is the traversal.

2. Confirm OSIV: at startup Boot logs a warning that `spring.jpa.open-in-view` is enabled by default. A thread dump or profile during the slow request shows the pattern `...BeanSerializer.serialize -> AbstractPersistentCollection.initialize -> ... -> PreparedStatement.executeQuery`: SQL being issued from inside JSON serialisation.

3. Read the overflow stack trace: Jackson frames or `hashCode`/`toString` frames (above).

4. For the set bug, a unit test reproduces it without a database: add to a `HashSet`, set the ID, assert `contains`. In production it shows up as duplicates in a collection, `orphanRemoval` not removing, or `remove()` returning false.

5. Find the rest of the class of problem:

```
# entity classes that also carry Lombok's generated equals/hashCode/toString
grep -rl "@Entity" --include=*.java src/main/java | xargs grep -lE "@Data|@EqualsAndHashCode|@ToString"
```

and list controller methods whose signatures mention entity types (the ArchUnit rule below does this exactly).

### Fix

Immediate mitigation for the endpoint: return a DTO built by a query, which loads only what is needed and nothing lazily.

```java
public record CustomerSummary(long id, String name, String email, long orderCount) {}

public interface CustomerRepository extends JpaRepository<Customer, Long> {
    @Query("""
           select new com.example.api.CustomerSummary(c.id, c.name, c.email, count(o))
             from Customer c left join c.orders o
            where c.id = :id
            group by c.id, c.name, c.email
           """)
    Optional<CustomerSummary> findSummary(@Param("id") long id);
}

@GetMapping("/customers/{id}")
CustomerSummary get(@PathVariable long id) {
    return customers.findSummary(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
}
```

Then turn OSIV off so that an accidental entity in a response fails immediately instead of loading the graph:

```properties
spring.jpa.open-in-view=false
```

Do that behind tests; endpoints that relied on lazy loading in the view will fail and each needs a DTO or an explicit fetch (S08).

Durable fix 1: entity identity written by hand. For a generated surrogate ID:

```java
@Entity
@Getter @Setter                       // not @Data
@ToString(onlyExplicitlyIncluded = true)
public class Order {
    @Id @GeneratedValue(strategy = GenerationType.SEQUENCE)
    @ToString.Include
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    private Customer customer;

    @Override
    public final boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || effectiveClass(this) != effectiveClass(o)) return false;
        Order other = (Order) o;
        return getId() != null && getId().equals(other.getId());   // getters: a proxy's fields are not populated
    }

    @Override
    public final int hashCode() {
        return effectiveClass(this).hashCode();                    // constant per class: stable across persist
    }

    private static Class<?> effectiveClass(Object o) {
        return o instanceof HibernateProxy p
            ? p.getHibernateLazyInitializer().getPersistentClass()
            : o.getClass();
    }
}
```

Two transient instances are equal only if they are the same object; after persist, equality is by ID; the hash code never changes. Where an immutable business key exists, use it instead:

```java
@NaturalId @Column(nullable = false, updatable = false, unique = true)
private String orderNumber;                       // assigned in the constructor
// equals/hashCode on orderNumber only
```

Durable fix 2: DTOs in both directions, mapped at compile time.

```java
public record UpdateCustomerRequest(@NotBlank String name, @Email String email) {}   // only what a client may set

@Mapper(componentModel = "spring")
public interface CustomerMapper {
    CustomerDto toDto(Customer c);                                    // called inside the transaction
    void apply(UpdateCustomerRequest req, @MappingTarget Customer c);
}
```

Durable fix 3: enforce it.

```java
@AnalyzeClasses(packages = "com.example")
class BoundaryRules {
    @ArchTest
    static final ArchRule web_layer_does_not_touch_entities =
        noClasses().that().resideInAPackage("..web..")
            .should().dependOnClassesThat().areAnnotatedWith(jakarta.persistence.Entity.class);
}
```

And ban the Lombok annotations on entities with a second rule or a build-time check.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `@JsonIgnore` / `@JsonManagedReference` / `@JsonBackReference` | Stops one cycle quickly | One global serialisation shape per entity; next association reopens the problem; API still coupled to schema | Emergency patch only |
| Jackson Hibernate module (skip uninitialised lazies) | No accidental loading | Response shape depends on what happened to be loaded; still exposes entities | Internal tools, if at all |
| DTO mapped from loaded entities (MapStruct) | Clear contract; mapping checked at compile time | Mapping code; must load the right graph first (fetch plan) | Write models and small reads |
| DTO projection straight from the query | Loads only needed columns, no persistence context cost | One query shape per view; no entity behaviour | Read endpoints, lists |
| Equality on business key | Stable before and after persist; meaningful | Needs a truly immutable unique key | When one exists |
| Equality on ID + constant hash code | Works with generated IDs and proxies | All instances of a class share a bucket: hash sets degrade to linear scans | Collections of modest size (most associations) |
| Application-assigned UUID at construction | ID never null; ordinary hash code | `save()` treats a non-null ID as existing unless you implement `Persistable` or have a `@Version`; index locality (D04) | New models where you control ID strategy |

### How the fix itself can fail

- Turning OSIV off in production without test coverage converts slow endpoints into 500s. Guardrail: integration tests per endpoint with OSIV off first; roll out per service.
- The mapper becomes the new traversal: MapStruct calling `getOrders()` inside the transaction still loads lazily, one query per association (N+1, S07). Guardrail: pair each DTO with a fetch plan (entity graph, fetch join or projection) and assert query counts in tests.
- DTO drift: a new sensitive field added to an entity is not exposed by default (good), but a new required field is not accepted by default either. That is the intended direction of failure.
- A constant hash code makes a `HashSet` or `HashMap` keyed by thousands of entities of one class slow. Guardrail: use ID-keyed maps for large in-memory sets.
- The architecture rule is bypassed by returning `Object`, `Map` or a generic wrapper built elsewhere. Guardrail: the package-dependency form of the rule (above) catches generic type arguments too; review exemptions.
- `equals` using `getClass()` directly breaks with proxies (a proxy is a subclass); `instanceof` alone breaks symmetry across inheritance. Use the effective persistent class.

### Follow-ups

**1.** Jackson discovers properties by getters and calls each one. A lazy to-many getter returns a Hibernate collection; iterating it issues a query if a session is open and throws if not. A lazy to-one returns a proxy; Jackson either fails on the proxy's internal handler property or, with a session open, initialises it and serialises the target. With OSIV on, the traversal continues through every reachable association, one query per uninitialised node. A bidirectional relation (customer → orders → customer) makes the object graph cyclic, so the traversal does not terminate by itself. `@JsonManagedReference`/`@JsonBackReference` and `@JsonIdentityInfo` cut or encode the cycle; `@JsonIgnore` removes a branch. All of them fix serialisation for one shape and leave the underlying design (the API is the schema) unchanged.

**2.** `@Data` generates all three from every field. `equals`/`hashCode`: (a) they include the mutable generated ID and other mutable fields, so the hash changes while the object sits in a hash collection; (b) they include associations, so computing a hash loads lazy collections and recurses through bidirectional links; (c) field-by-field equality is not entity identity: the same row loaded twice with one changed field is "different", and two unsaved objects with the same field values are "equal". `toString`: includes associations, so a log statement triggers queries, can recurse forever, and can put personal data in logs. `@Data` also generates setters for everything, including the ID and version.

**3.** By something that does not change for the life of the object across the transient, managed and detached states. Best: an immutable business (natural) key assigned at construction. Otherwise the primary key, with `equals` true only when both IDs are non-null and equal, and a `hashCode` that is constant for the class so that it is stable across persist. Or assign the ID in the constructor (UUID) so it is never null. Whatever the choice: compare through getters, compare the persistent class rather than the runtime class so proxies work, never include associations, and keep it consistent within an inheritance hierarchy.

**4.** Costs: code to write and keep in step, CPU and allocation for copying (small next to the query), and the temptation to make one DTO per entity, which recreates the coupling. Keeping it manageable: generate mappers at compile time (MapStruct) so missing fields are build warnings or errors; use records; shape DTOs per use case, not per table; for reads, project straight into the DTO in the query (constructor expressions or interface projections) so there is no entity and no mapping step; and for writes, apply a request DTO to a loaded entity through explicit methods. The cost buys a stable API, bounded queries and no accidental exposure.

**5.** Two, in opposite directions. Outbound: every field of the entity and of everything reachable is exposed unless someone remembered to hide it: password hashes, internal flags, other customers' data through associations. A newly added column is public by default. Inbound: binding a request body to an entity lets the client set fields it should not (role, credit limit, owner ID, version, even the ID of a different row), which is mass assignment. OWASP's API Security Top 10 (2023) groups both as broken object property level authorisation. DTOs make the allowed properties an explicit list in both directions. It also leaks the schema, which constrains every later migration.

### What a weak answer misses

- That OSIV is what turns a design smell into 9,000 queries, and that failing fast with it off is preferable.
- The second source of recursion: Lombok's generated `hashCode`/`toString`, independent of Jackson.
- Why the set "lost" the entity: the hash changed after insertion; and that a constant hash code is the deliberate remedy with a known cost.
- Proxy-aware equality (effective class, getters instead of fields).
- The inbound risk (mass assignment), not only data exposure.

Related: S07 (N+1 and fetch plans), S08 (open-session-in-view and connection holding), S09 (persistence-context cost), S28 (object-level authorisation), S37 (API compatibility), D04 (UUID keys).

---

## S15 — A paged search that spends most of its time counting

### The 60-second answer

`Page<T>` promises a total, so Spring Data runs a second query, `select count(...)` with the same predicates, on every request. In an MVCC database a count is not stored anywhere; it is computed by visiting every matching index entry or row, so on 300 million rows it costs seconds while the 20-row page costs milliseconds. Most users never need an exact total. I would switch the endpoint to keyset (cursor) scrolling, which needs no count and no deep offset, show "more results" instead of "page 1 of 4 million", and where a number is needed provide a capped count ("10,000+") or a planner estimate, computed lazily or cached. Because the filters are dynamic, I would also constrain them: every query must include an indexed anchor (tenant plus a time range, for example), sorts come from an allow-list that matches indexes, and a statement timeout bounds anything that slips through. The export is a different workload: stream it with a server-side cursor inside a read-only transaction, or better, run it as an asynchronous job that pages by key and writes to object storage, on a replica and its own small pool.

### Mechanism from first principles

Why the count is expensive. PostgreSQL keeps multiple versions of rows and each transaction sees its own snapshot, so "how many rows match" depends on who is asking and cannot be kept as a single number. The executor must find every matching entry. In the best case that is an index-only scan over the matching range, with a heap visit for every page not marked all-visible; in the worst case (a filter that no index serves) it is a scan of the table.

```
data query :  WHERE status='OPEN' ORDER BY created_at DESC, id DESC LIMIT 20
              -> walk the index from the top, stop after 20 entries        ~40 ms

count query:  SELECT count(*) WHERE status='OPEN'
              -> visit ALL matching entries: if 15% of 300 M match = 45 M index entries
                 at ~10 M entries/s per worker = 4.5 s, more with heap fetches   ~6 s
```

The `LIMIT` query stops early; the count cannot. The count's cost is proportional to the result size, the page's cost to the page size. Spring Data does skip the count in one case: when the page is the first one and comes back with fewer rows than the page size, the total is known. On a 300-million-row table that almost never applies.

Offset has the same shape as count. `OFFSET 100000 LIMIT 20` reads and discards 100,000 rows (D02). Keyset pagination replaces "skip N" with "start after this key":

```sql
SELECT id, created_at, ...
FROM   ticket
WHERE  tenant_id = :t AND status = 'OPEN'
  AND  (created_at, id) < (:lastCreatedAt, :lastId)      -- row-value comparison
ORDER  BY created_at DESC, id DESC
LIMIT  51;                                               -- size + 1 to learn whether more exist
```

With an index on `(tenant_id, status, created_at DESC, id DESC)` this is an index seek to the cursor position and a read of 51 entries, at any depth.

Why the export dies. `findAll()` materialises the full result as a `List` of managed entities. Each entity costs its own fields plus a snapshot copy for dirty checking plus persistence-context bookkeeping (S09). At roughly 1 KB per entity all told, even 10 million rows is 10 GB. Separately, some JDBC drivers buffer the entire result set in memory unless told otherwise: the PostgreSQL driver fetches all rows by default and uses a server-side cursor only when auto-commit is off, the statement is forward-only and a fetch size is set; MySQL Connector/J buffers everything unless the fetch size is `Integer.MIN_VALUE` (row streaming) or `useCursorFetch=true` with a positive fetch size.

### Diagnosis

1. Split the time. `logging.level.org.hibernate.SQL=DEBUG` shows two statements per request: the page and `select count(...)`. `pg_stat_statements` gives the mean time of each:

```sql
SELECT calls, round(mean_exec_time) AS mean_ms, rows, left(query, 90)
FROM pg_stat_statements WHERE query ILIKE '%from ticket%' ORDER BY total_exec_time DESC LIMIT 10;
```

2. Explain the count:

```sql
EXPLAIN (ANALYZE, BUFFERS) SELECT count(*) FROM ticket WHERE tenant_id = 42 AND status = 'OPEN';
```

Right hypothesis looks like `Parallel Index Only Scan ... rows=45000000 ... Heap Fetches: 8123456` or `Parallel Seq Scan` with `Rows Removed by Filter` in the hundreds of millions, and `Buffers: shared read=` in the millions.

3. Which filter combinations occur, and which have no index? Log the normalised filter set (names of the fields used and the sort) per request and count them. Typically five combinations make up 95% of traffic and a long tail of rare combinations produce the worst queries.

4. Export: heap dump or the `OutOfMemoryError` stack. Frames in the driver reading the result (`PgResultSet`, `QueryExecutorImpl`) mean the driver buffered everything; frames in Hibernate's loader or `ArrayList.grow` mean entity materialisation. Check the three cursor conditions: transaction present, fetch size set, forward-only.

5. Check how deep users actually page (page-number histogram from access logs). Usually almost nobody goes past page 5, which settles the product argument about removing page numbers.

### Fix

Immediate mitigation: return a `Slice` so no count is issued, and cap the page size.

```java
// Fluent API on JpaSpecificationExecutor; slice(...) exists from Spring Data 3.5.
Slice<TicketRow> page = repo.findBy(spec,
        q -> q.as(TicketRow.class).slice(PageRequest.of(pageNo, 50, Sort.by(DESC, "createdAt", "id"))));
```

```properties
spring.data.web.pageable.max-page-size=100
```

On older Spring Data versions, write the query with `LIMIT size + 1` yourself or expose derived queries returning `Slice`. `Slice` still uses offsets, so limit the reachable depth (for example reject offsets beyond 10,000).

Durable fix 1: keyset scrolling (Spring Data 3.1+).

```java
public interface TicketRepository extends JpaRepository<Ticket, Long>, JpaSpecificationExecutor<Ticket> {}

public CursorPage<TicketRow> search(TicketFilter f, @Nullable String cursor) {
    Specification<Ticket> spec = TicketSpecs.from(f);                 // validated filter -> predicates
    Sort sort = Sort.by(Sort.Direction.DESC, "createdAt", "id");      // unique tiebreaker is mandatory
    KeysetScrollPosition pos = cursor == null
        ? ScrollPosition.keyset()
        : ScrollPosition.forward(cursorCodec.decode(cursor));         // signed, opaque map {createdAt, id}

    Window<TicketRow> w = repo.findBy(spec, q -> q.as(TicketRow.class).sortBy(sort).limit(50).scroll(pos));

    String next = w.hasNext()
        ? cursorCodec.encode(((KeysetScrollPosition) w.positionAt(w.size() - 1)).getKeys())
        : null;
    return new CursorPage<>(w.getContent(), next);
}
```

```sql
CREATE INDEX CONCURRENTLY ix_ticket_tenant_status_created
    ON ticket (tenant_id, status, created_at DESC, id DESC);
```

Durable fix 2: totals without the exact count, on a separate optional call.

```sql
-- Capped count: exact up to 10,000, otherwise "10,000+". Cost bounded by the cap.
SELECT count(*) FROM (
    SELECT 1 FROM ticket WHERE tenant_id = :t AND status = :s LIMIT 10001
) capped;

-- Whole-table estimate maintained by autovacuum/analyze:
SELECT reltuples::bigint FROM pg_class WHERE oid = 'public.ticket'::regclass;
```

For filtered estimates, the planner's row estimate from `EXPLAIN (FORMAT JSON)` of the query is available at no execution cost and is accurate to the quality of the statistics; label it as approximate.

Durable fix 3: the export streams, or becomes a job.

```java
public interface TicketRepository extends JpaRepository<Ticket, Long> {
    @QueryHints(@QueryHint(name = org.hibernate.jpa.HibernateHints.HINT_FETCH_SIZE, value = "1000"))
    @Query("select new com.example.export.TicketCsvRow(t.id, t.createdAt, t.status, t.subject) from Ticket t where t.tenantId = :tenant")
    Stream<TicketCsvRow> streamForExport(@Param("tenant") long tenant);
}

@Transactional(readOnly = true)                       // cursor needs a transaction (auto-commit off)
public void export(long tenant, Writer out) {
    try (Stream<TicketCsvRow> rows = repo.streamForExport(tenant)) {   // close the stream: it holds the cursor
        rows.forEach(r -> csv.write(out, r));
    }
}
```

The projection avoids managed entities altogether; if entities must be loaded, detach or clear the persistence context every few thousand rows. For anything large, prefer an asynchronous job (S38) that pages by key in short transactions, writes to object storage and hands the client a link:

```java
long lastId = checkpoint.orElse(0L);
List<TicketCsvRow> chunk;
do {
    chunk = repo.findChunk(tenant, lastId, PageRequest.ofSize(5_000));   // where t.id > :lastId order by t.id
    writer.append(chunk);
    if (!chunk.isEmpty()) lastId = chunk.get(chunk.size() - 1).id();
    checkpoints.save(jobId, lastId);                                      // restartable
} while (chunk.size() == 5_000);
```

Durable fix 4: budgets on the search path.

```sql
ALTER ROLE search_api SET statement_timeout = '2s';
```

plus the JPA hint `jakarta.persistence.query.timeout` (milliseconds) on the query, a dedicated pool for search so it cannot starve the write path, and validation that rejects filter sets without an indexed anchor.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `Page` (offset + exact count) | Page numbers, exact totals | Count proportional to result size; deep offsets proportional to depth | Small tables, admin screens with tight filters |
| `Slice` (offset, size + 1) | No count | Still pays for deep offsets; no total | Quick win; infinite scroll over shallow depth |
| Keyset `Window` | Constant cost at any depth; stable under inserts | No jump to page N; needs a unique total order and a matching index; cursor must encode the sort | Large tables, feeds, APIs |
| Capped count | Honest "N+" with bounded cost | Not exact above the cap | UI that wants a number |
| Planner estimate | Free | Can be off by a large factor for correlated filters | "About 4 million results" |
| Search engine (OpenSearch/Elasticsearch) | Arbitrary filter combinations, cheap approximate totals, facets | Second store, eventual consistency, indexing pipeline | Many optional filters, full-text |
| Streaming export in one transaction | Consistent snapshot, simple | Holds a connection and a snapshot for the duration; client disconnects mid-stream | Medium exports (seconds to a minute) |
| Chunked asynchronous export | Restartable, bounded transactions, off the request path | Not a single snapshot; job infrastructure | Large exports |

### How the fix itself can fail

- Keyset without a unique tiebreaker skips or repeats rows that share the sort value. Always end the sort with the primary key.
- Keyset over nullable or mutable sort columns: rows that change sort value while a user scrolls appear twice or never. Sort on immutable columns for cursors, or accept and document it.
- Clients tamper with cursors. Guardrail: sign or encrypt the cursor and re-apply the caller's own filters and tenant on every request; the cursor is a position, not an authorisation.
- Streaming holds one connection and, on the primary, one long snapshot, which delays vacuum for the whole database (D12, D39). Guardrail: run on a replica, cap duration, dedicated pool of two or three connections.
- On a replica, a long query can be cancelled by replay conflicts. Guardrail: the chunked job, which tolerates restarts.
- A statement timeout that is too tight kills legitimate queries when the cache is cold. Guardrail: set it per role or per query class, monitor timeouts as a metric, and pair it with index coverage for the allowed filters.
- Estimates shown as exact numbers generate support tickets. Label them.

### Follow-ups

**1.** Because the database has to visit every matching row version visible to the snapshot; there is no maintained counter under MVCC. The time is proportional to matching rows, and it gets worse when the filter has no supporting index, when the visibility map is stale (heap fetches) or when the `Specification` adds joins that the count repeats. Alternatives: do not count (`Slice`, keyset); count up to a cap; use the planner's estimate or table statistics; cache counts per normalised filter for a minute; maintain counters for the few facets that matter (per tenant and status) with triggers or a stream; compute the count asynchronously and fill it in; or hand search to an engine built for approximate totals.

**2.** `Page` needs the content query with offset and limit, plus a count query that Spring Data derives (or you supply with `countQuery`); it needs a countable query, which is awkward with `DISTINCT`, grouping or fetch joins. `Slice` needs only the content query, issued with limit size + 1 to learn whether there is a next slice; it still uses an offset. Keyset scrolling (`Window` with `ScrollPosition.keyset()`) needs a sort that is a deterministic total order (unique tiebreaker), the sort keys present in the result so the next position can be extracted, an index that matches filters then sort, and a client that can live without jumping to arbitrary pages. Offset-based `ScrollPosition.offset()` also exists and has the offset cost.

**3.** An index helps when the query's equality predicates cover a leading prefix of the index and the sort or range continues on the following columns. With n optional filters there are 2^n combinations and a handful of sorts; you cannot index them all, and each index slows writes (D07). So design it the other way round: decide the supported access paths (required anchor columns such as tenant and a bounded time range; allowed sorts), build composite indexes for those, and let the remaining optional filters be applied as residual predicates on an already-small range. For free-form combinations, substring search or JSON attributes, use the appropriate index type or a search engine (D06). Also watch for `Specification` idioms that defeat indexes: `lower(col) like '%x%'`, `OR` across columns, and optional predicates written as `(:p is null or col = :p)`.

**4.** Three layers must cooperate. Repository: return `Stream<T>` (or use `ScrollableResults`), with the fetch-size hint. Transaction: the stream must be consumed inside a transaction, because the cursor lives only while auto-commit is off, and closed with try-with-resources. Driver: PostgreSQL uses a cursor only with auto-commit off, forward-only result set and a non-zero fetch size (`defaultRowFetchSize` can set it globally); MySQL needs `Integer.MIN_VALUE` or `useCursorFetch=true`. Then keep heap flat: project to DTOs or use a `StatelessSession`, or detach/clear periodically; write to the response as you go (`StreamingResponseBody`) and remember the connection is held until the client has received everything. Verify by watching heap during an export of a few million rows.

**5.** Make cost a property of the API, not of the caller's imagination. Validate filters against an allow-list and require an anchor; allow only indexed sorts; cap page size and depth; set statement timeouts at role level and query level; give search its own connection pool and, ideally, a replica; rate-limit per tenant; and for borderline cases run `EXPLAIN` first and reject plans whose estimated cost exceeds a threshold. Monitor `pg_stat_statements` for new query shapes after each release, and treat an unindexed combination that reaches production as a defect in validation.

### What a weak answer misses

- Why count is inherently proportional to result size under MVCC, and that `LIMIT` cannot help it.
- That `Slice` removes the count but keeps the offset problem.
- The driver conditions for real streaming; setting a fetch size alone often does nothing.
- The cost of a streaming export to the database: one connection and one long snapshot.
- That dynamic filters need a product decision (supported access paths), not more indexes.

Related: D02 (deep offsets and keyset), D06 (substring and JSON filters), D07 (index write cost), D12 (long transactions), S07 (count and fetch-join pagination), S09 (large reads and the persistence context), S22 (chunked jobs), S38 (asynchronous exports).

---

## S16 — 300 pods × 50 connections

### The 60-second answer

A connection pool should be sized from what the database can execute, not from what the application would like to open. A 32-core PostgreSQL does its best work with something like 60–100 statements executing at once; beyond that, extra active sessions add context switches and lock contention and reduce throughput, which is the thrashing at 1,500. The fleet is configured for 300 × 50 = 15,000 connections against a limit of 2,000, so the arithmetic fails before performance does. Raising `max_connections` to 20,000 removes the error message and makes the overload worse. The fix has two parts. First, a budget: decide the number of server connections the database should have (about 100 here), and derive everything else from it, including autoscaling maximum and deploy surge. Second, because 100 ÷ 300 pods is less than one connection per pod, put a transaction-mode pooler (PgBouncer) between the fleet and the database: pods keep small pools of cheap client connections, the pooler multiplexes them onto the budgeted server connections, and excess demand queues briefly in the pooler instead of inside the database. Then audit what transaction pooling breaks (session state), fix timeouts, and make the per-pod pool size a platform-enforced parameter.

### Mechanism from first principles

Each PostgreSQL connection is an operating-system process. The cores can run 32 of them at a time; processes waiting on disk or network leave a core free for another, which is why the useful number is somewhat above the core count. HikariCP's pool-sizing guidance gives the starting point for the database as a whole:

```
connections ≈ (core_count × 2) + effective_spindle_count
            = (32 × 2) + 1  ≈ 65          (treat SSD storage as ~1)
```

That is a total for all clients, to be tuned by load test, not a per-pod figure.

What happens above it. With 1,500 active sessions on 32 cores there are about 47 runnable processes per core. Time goes to:

```
throughput
   ^            ___________
   |          /             \___
   |        /                    \____            contention + coherency costs dominate
   |      /                            \______
   |    /
   +---+---------+---------------------------> active sessions
       32      ~65-100                  1,500
```

- Context switching and cold CPU caches: each switch discards cache and translation-buffer state.
- Lock contention inside the server: lightweight locks on shared structures (buffer mapping, write-ahead-log insertion, the process array used to build snapshots) are held for microseconds, but a holder that is descheduled while holding one stalls everyone queued behind it.
- Memory: each backend can use `work_mem` per sort or hash node; 1,500 sessions × a few such nodes × tens of megabytes is far more than the buffer cache can spare, so the machine swaps or the kernel kills a process.
- Row and page lock queues grow, transactions take longer, hold their locks longer, and the effect compounds.

This is why a queue in front of the database beats concurrency inside it: a request waiting in a pool costs a few hundred bytes and no locks.

Why not `max_connections = 20,000`. Shared-memory structures (lock table, process array) are sized from it; every connection is a process with several megabytes of private memory even when idle; and the setting does nothing to limit how many are active at once, which is the actual problem. It also removes the last safety valve.

The arithmetic of the topology. Per-pod need is throughput × connection hold time. If a pod serves 100 requests/s and each holds a connection for 5 ms, average concurrent use is 100 × 0.005 = 0.5 connections; a pool of 5 covers bursts tenfold. A pool of 50 is 100 times the average need. Fleet-wide, 300 pods × 0.5 = 150 concurrently busy connections at peak if nothing limits them: already beyond what 32 cores handle well, so either queries get faster, the database gets bigger, or a replica takes reads. The pooler makes that limit explicit.

```
 300 pods (surge: 375)                      PgBouncer × N                    PostgreSQL (32 cores)
 Hikari max 5-10 each     client conns      pool_mode = transaction          max_connections = 300
 up to 3,750 client conns ------------->    max_db_connections = 100  ---->  ~100 server connections
                                            excess transactions wait here     + admin, replication, migrations
```

### Diagnosis

1. The refusal. Server and client logs show `FATAL: sorry, too many clients already`, or the variant about remaining slots being reserved for superuser roles. On the application side HikariCP logs pool-initialisation or connection-creation failures, then `Connection is not available, request timed out after 30000ms`.

2. Who holds the connections and what they are doing:

```sql
SELECT usename, application_name, state, count(*)
FROM pg_stat_activity WHERE backend_type = 'client backend'
GROUP BY 1, 2, 3 ORDER BY 4 DESC;
```

Typical finding: most of 2,000 sessions `idle`, so pools are far larger than needed; during the thrash, 1,500 `active`.

3. Why active sessions are slow:

```sql
SELECT wait_event_type, wait_event, count(*)
FROM pg_stat_activity WHERE state = 'active'
GROUP BY 1, 2 ORDER BY 3 DESC;
```

Thrashing shows as many sessions with no wait event (wanting CPU) alongside `LWLock` waits. On the host: run-queue length far above 32 in `vmstat 1` (column `r`), high context switches (`cs`), high system CPU.

4. Per-pod reality. Micrometer's HikariCP meters: `hikaricp.connections.active` (how many are really in use; expect a p99 of 2–5 out of 50), `hikaricp.connections.pending`, `hikaricp.connections.usage` (hold time), `hikaricp.connections.acquire` (wait time). Low active with high maximum is the evidence for shrinking.

5. Find the knee. Load-test the database with a fixed client count sweep (for example `pgbench -c 16/32/64/128/256 -j 8 -T 60` with a representative script) and plot transactions per second and p99. Choose the budget slightly below the peak.

### Fix

Immediate mitigation: shrink the pools; it is a configuration change. Per-pod size from the budget, including surge: with a 25% surge, 375 pods can exist. With direct connections and `max_connections = 2,000` minus about 100 reserved for administration, replication and migrations: 1,900 ÷ 375 ≈ 5.

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 5
      minimum-idle: 5            # fixed-size pool (the HikariCP recommendation and default behaviour)
      connection-timeout: 2000   # ms; fail fast instead of the 30 s default
      max-lifetime: 1500000      # 25 min; must be shorter than any server, proxy or firewall limit
      keepalive-time: 120000     # ms; keeps idle connections from being dropped by network devices
      validation-timeout: 1000
```

That stops the refusals, but 1,875 direct connections can still all become active at once. Durable fix: a pooler that enforces the budget.

```ini
; pgbouncer.ini
[databases]
orders = host=pg-primary.internal port=5432 dbname=orders

[pgbouncer]
pool_mode = transaction
max_client_conn = 10000          ; client side: cheap
default_pool_size = 80           ; server connections per (database, user) pair
max_db_connections = 100         ; hard ceiling towards the database
reserve_pool_size = 10
reserve_pool_timeout = 3
query_wait_timeout = 5           ; seconds a client may wait for a server connection (default is 120)
server_idle_timeout = 600
max_prepared_statements = 200    ; PgBouncer 1.21+: protocol-level prepared statements in transaction mode
```

Application side, pointing at the pooler:

```yaml
spring:
  datasource:
    url: jdbc:postgresql://pgbouncer.internal:6432/orders?connectTimeout=2&socketTimeout=30&tcpKeepAlive=true
    hikari:
      maximum-pool-size: 10      # bounded by the pod's own concurrency, not by the database
      minimum-idle: 10
      connection-timeout: 2000
```

On PgBouncer older than 1.21, add `prepareThreshold=0` to the JDBC URL so the driver never creates server-side prepared statements. On the database, set limits that make the budget real:

```sql
ALTER ROLE orders_app CONNECTION LIMIT 120;
ALTER ROLE orders_app SET statement_timeout = '5s';
ALTER ROLE orders_app SET idle_in_transaction_session_timeout = '15s';
```

Before switching traffic, audit for session state that transaction pooling breaks (follow-up 3), run the pooler with at least two instances behind a load balancer or as a per-node daemon, and move one service at a time.

Make it a platform parameter: the shared starter sets pool defaults; a deploy-time check computes `maxReplicas × (1 + surge) × maximumPoolSize` per database and fails the pipeline if the sum across services exceeds the budget; dashboards show budget versus actual.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Shrink per-pod pools only | Immediate; no new component | Budget divides by pod count; at high pod counts a pool of 1–2 per pod queues unevenly; no cap on fleet-wide active sessions | Up to a few dozen pods per database |
| Raise `max_connections` | Stops the error | More memory, more contention, no protection | Only as a small adjustment with a pooler in place |
| PgBouncer, transaction mode | Thousands of clients on tens of server connections; queueing outside the database | Session features break; another hop and component; single-threaded per process | Large or autoscaled fleets |
| PgBouncer, session mode | No semantic change | No multiplexing benefit beyond connection reuse | Clients that need session state |
| Managed proxy (for example RDS Proxy) | Operated for you; failover handling | Cost; "pinning" to a server connection when session state is detected removes the benefit | Managed databases where pinning triggers are avoidable |
| Read replicas for reads | Adds cores for read load | Replication lag (S20, D15) | Read-heavy services |
| Fewer, larger pods | Fewer pools to feed | Less granular scaling, bigger blast radius | When pod count is driven by a low per-pod thread limit |

### How the fix itself can fail

- Pool too small for the code: any path that needs two connections per thread at once (for example `REQUIRES_NEW`) can deadlock a small pool (S19). Guardrail: find those paths before shrinking; pool ≥ threads × (connections per thread − 1) + 1 or, better, remove the nested acquisition.
- The pooler becomes the bottleneck or the single point of failure. One PgBouncer process uses one core. Guardrail: several instances, health checks, alert on `cl_waiting` and `maxwait` from `SHOW POOLS;`.
- Queueing moves to the pooler; with a long `query_wait_timeout` requests wait silently. Guardrail: short wait timeout, short Hikari `connection-timeout`, and load shedding upstream.
- Session-state bugs appear as data bugs: a `SET search_path` or `SET ROLE` that leaks to the next client, an advisory lock "held" by nobody. Guardrail: grep and test for session features before migration; use transaction-scoped forms.
- An idle-in-transaction client pins a server connection: transaction pooling only releases at commit or rollback. One slow transaction per pod can consume the entire budget (S17). Guardrail: `idle_in_transaction_session_timeout`.
- Uniform `max-lifetime` across pods started together causes synchronised reconnects. HikariCP applies a small random variance per connection; do not defeat it by restarting all pods at once.

### Follow-ups

**1.** Because the database's resources are fixed and work beyond them is not parallel, it is interleaved. Past the point where all cores are busy, each additional active session adds context switches, cache misses, memory pressure and, most importantly, contention on internal locks and on rows; a lock holder that loses the CPU delays every waiter. Transactions take longer, so they hold locks and snapshots longer, which slows others further. Throughput peaks around a small multiple of the core count and then declines, while latency rises sharply. Limiting concurrency and queueing outside the database keeps it at the peak.

**2.** Top-down, then bottom-up. Top-down: the database budget (about 65–100 here, confirmed by load test), minus reserved connections, divided across all services and their maximum pod counts including deploy surge. Bottom-up: a pod needs roughly peak request rate × connection hold time, with headroom for variance, and never fewer than the deadlock-free minimum for its code. If bottom-up exceeds top-down, the answer is not a bigger pool: shorten hold times, add replicas or put a pooler in between. With autoscaling, the pool size must be computed against `maxReplicas`, not current replicas, or scaling out during a spike exhausts connections exactly when load is highest; with a pooler the per-pod pool no longer needs to shrink as pods grow.

**3.** It gives multiplexing: a server connection is assigned to a client only for the duration of a transaction, so thousands of mostly idle client connections share tens of server connections, and waiting happens in the pooler. What breaks is anything that assumes the same server session across transactions: session-level `SET` (use `SET LOCAL`), session-level advisory locks (use `pg_advisory_xact_lock`), `LISTEN`/`NOTIFY`, `WITH HOLD` cursors, temporary tables that outlive a transaction, and session-scoped prepared statements. Protocol-level prepared statements are supported in transaction mode from PgBouncer 1.21 through `max_prepared_statements`; before that, disable server-side prepares in the driver (`prepareThreshold=0`). Libraries matter too: migration tools and schedulers often use session advisory locks and should connect directly.

**4.** `minimumIdle`: leave it equal to `maximumPoolSize` (the default) for a fixed-size pool; a pool that grows under load opens connections at the worst moment. `maxLifetime` (default 30 minutes): a few minutes shorter than any limit imposed by the database, proxy or firewall, so the pool retires connections before something else kills them. `idleTimeout` only matters when `minimumIdle` is lower than the maximum. `keepaliveTime`: periodically validates idle connections so network devices do not drop them; its default has differed between HikariCP versions, so set it explicitly. `connectionTimeout`: the default 30 s is far too long on a request path; 1–3 s turns saturation into fast, visible failures. Add driver timeouts (`connectTimeout`, `socketTimeout`), a server `statement_timeout`, and `leakDetectionThreshold` at a few seconds in non-production to catch long holds.

**5.** Old and new pods coexist: with a rolling update the count is replicas + surge, and terminating pods keep their connections until they exit, which can be the full grace period. Fixed-size pools open all their connections at start, so a large surge creates a burst of new connections (process creation, authentication, TLS) on the database. Budget for replicas × (1 + surge), keep the surge modest, make sure pods close the pool on shutdown (Boot does when the context closes gracefully), and stagger rollouts. With a pooler, the surge is client connections only and the server side does not notice. Blue-green deploys double the fleet and need the same check.

### What a weak answer misses

- That the constraint is active sessions per core, and `max_connections` is only a ceiling.
- Autoscaling maximum and deploy surge in the budget arithmetic.
- That 300 pods cannot share ~100 connections without a multiplexer, whatever the per-pod setting.
- The specific session features transaction pooling breaks, and the prepared-statement version boundary.
- That one idle-in-transaction client defeats transaction pooling.

Related: S08 and S17 (connection hold time), S19 (pool-starvation deadlock), S06 and J02 (virtual threads remove the thread limit in front of the pool), S02 (reconnect stampede), D20 (failover and pools), D12 (idle transactions).

---

## S17 — A slow payment provider exhausted the connection pool

### The 60-second answer

`@Transactional` on `placeOrder()` means a database connection is checked out when the method starts and returned when it ends, and the HTTP call sits in the middle. The connection is idle for the whole provider call, but it is unavailable to anyone else. Capacity is pool size ÷ hold time: with 20 connections and an 8 s provider, the service can run 2.5 orders per second; at 30 orders per second the pool is empty in under a second, and every other endpoint then waits up to the 30 s connection timeout on the same pool. That is how a payment problem became a whole-service outage. The fix is to make transactions cover only database work: a short transaction that records the order and a payment attempt as pending, the provider call with no transaction and with a timeout and an idempotency key, then a second short transaction that records the outcome. That creates a new consistency problem (the process can die between the steps, or the call can time out with an unknown result), so it needs an explicit state machine and a reconciliation job. Around it: timeouts, a concurrency limit on provider calls, a short pool timeout, and a detector that flags any remote call made while a transaction is active.

### Mechanism from first principles

```
              connection checked out ------------------------------------------- returned
thread:  BEGIN | INSERT order (5 ms) |  HTTP POST /charges  (200 ms ... 8,000 ms) | UPDATE (5 ms) | COMMIT
database:        active                 idle in transaction                         active
```

Hold time per order: about 10 ms of SQL + provider latency.

| Provider latency | Hold time | Max orders/s with 20 connections | With the fix (hold ≈ 10 ms) |
|---|---|---|---|
| 200 ms | 0.21 s | 20 ÷ 0.21 ≈ 95 | 20 ÷ 0.010 = 2,000 |
| 8 s | 8.01 s | 20 ÷ 8.01 ≈ 2.5 | 2,000 |

At an arrival rate of 30 orders/s and a service rate of 2.5/s, the 20 connections are all taken after 20 ÷ (30 − 2.5) ≈ 0.7 s. From then on every `getConnection()` in the process queues. HikariCP hands connections to waiters as they are returned, 2.5 per second, to a queue growing by tens per second. Each waiter blocks its request thread for up to `connectionTimeout` (30 s by default), then fails with `SQLTransientConnectionException: HikariPool-1 - Connection is not available, request timed out after 30000ms`. Tomcat's 200 worker threads are all blocked within a few seconds, so even endpoints that do not use the database stop answering. The failure spread through two shared resources: the pool, then the thread pool.

The database sees almost no load: 20 sessions in state `idle in transaction`. But those sessions are not harmless: each holds the row lock on its inserted order and a transaction ID that holds back vacuum (D12).

When exactly is the connection taken? With Spring's `JpaTransactionManager` and Hibernate defaults, at transaction begin, because Hibernate has to switch off auto-commit on the connection. If the pool is configured with auto-commit off and Hibernate is told so (`hibernate.connection.provider_disables_autocommit=true`), acquisition is delayed until the first statement. That delay does not help here, since the insert precedes the HTTP call; it does help methods that call a remote service first and touch the database afterwards.

One more property to know: the transaction timeout does not interrupt the HTTP call. `@Transactional(timeout = 5)` is applied as a deadline on subsequent JDBC statements; a thread blocked in a socket read is not woken. The transaction fails only when it next touches the database, after the provider has finally answered.

### Diagnosis

1. Pool metrics: `hikaricp.connections.active` equals the maximum, `hikaricp.connections.pending` climbs, and `hikaricp.connections.usage` (how long connections are held) jumps from about 0.2 s to 8 s. Usage time tracking provider latency is the signature.

2. Database:

```sql
SELECT pid, state, now() - xact_start AS xact_age, now() - state_change AS idle_for, left(query, 60) AS last_query
FROM pg_stat_activity
WHERE state = 'idle in transaction' AND application_name = 'order-service'
ORDER BY xact_start;
```

Twenty rows per pod, last query `insert into orders ...`, idle for seconds.

3. Thread dump (`jcmd <pid> Thread.print`). Two populations: about 20 threads in `placeOrder` blocked in a socket read inside the HTTP client, with `TransactionInterceptor.invoke` lower in the same stack; and the rest parked in `HikariPool.getConnection` (`ConcurrentBag.borrow`). The first group shows what the connections are waiting for.

4. Leak detection, if enabled (follow-up 3), logs the borrowing stack for each connection held past the threshold.

5. Tracing: a database transaction span whose child is an HTTP client span that accounts for nearly all of its duration.

### Fix

Immediate mitigation, without a redesign: put a tight timeout on the provider call (2–3 s), cap concurrent provider calls below the pool size so payments cannot take every connection, and shorten the pool wait so other endpoints fail fast instead of hanging.

```yaml
spring:
  datasource:
    hikari:
      connection-timeout: 1500
resilience4j:
  bulkhead:
    instances:
      payment:
        max-concurrent-calls: 10      # pool is 20: payments can hold at most half
        max-wait-duration: 0
  timelimiter:
    instances:
      payment:
        timeout-duration: 3s
```

Durable fix: three steps, two short transactions, no transaction across the call.

```java
@Service
class PlaceOrderService {                               // deliberately NOT @Transactional
    private final TransactionTemplate tx;
    private final PaymentClient payments;               // connect timeout 1 s, response timeout 3 s

    public OrderResult placeOrder(PlaceOrder cmd) {
        // Step 1: short transaction. Order and payment attempt are durable before any money moves.
        PaymentAttempt attempt = tx.execute(s -> {
            Order order = orders.save(Order.pendingPayment(cmd));
            return attempts.save(PaymentAttempt.started(order.getId(), UUID.randomUUID(), cmd.amount()));
        });

        // Step 2: no transaction, no connection held. The idempotency key makes a repeat safe.
        PaymentOutcome outcome;
        try {
            outcome = payments.charge(attempt.getIdempotencyKey(), attempt.getAmount());
        } catch (PaymentTimeoutException | CallNotPermittedException e) {
            outcome = PaymentOutcome.unknown();         // unknown is not failed: do not cancel, do not retry blindly
        }

        // Step 3: short transaction, guarded transition.
        PaymentOutcome result = outcome;
        return tx.execute(s -> {
            int updated = orders.transition(attempt.getOrderId(),
                                            OrderStatus.PENDING_PAYMENT, result.targetStatus());
            attempts.record(attempt.getId(), result);
            return OrderResult.of(attempt.getOrderId(), updated == 1 ? result.targetStatus() : orders.statusOf(attempt.getOrderId()));
        });
    }
}
```

```java
@Modifying
@Query("update Order o set o.status = :to, o.version = o.version + 1 where o.id = :id and o.status = :from")
int transition(@Param("id") long id, @Param("from") OrderStatus from, @Param("to") OrderStatus to);
```

States: `PENDING_PAYMENT → PAID | PAYMENT_FAILED | PAYMENT_UNKNOWN`, and `PAYMENT_UNKNOWN → PAID | PAYMENT_FAILED` by reconciliation. A sweeper closes the gaps:

```java
@Scheduled(fixedDelay = 30_000)
void reconcile() {
    for (PaymentAttempt a : attempts.findUnresolvedOlderThan(Duration.ofMinutes(2), 200)) {   // SKIP LOCKED batch
        PaymentOutcome o = payments.lookup(a.getIdempotencyKey());     // ask the provider what happened
        tx.executeWithoutResult(s -> { orders.transition(a.getOrderId(), a.currentStatus(), o.targetStatus());
                                       attempts.record(a.getId(), o); });
    }
}
```

Server-side guard so the pattern cannot silently return:

```sql
ALTER ROLE orders_app SET idle_in_transaction_session_timeout = '10s';
```

And a detector in the HTTP client:

```java
class NoRemoteCallInTransactionInterceptor implements ClientHttpRequestInterceptor {
    private final Counter violations;
    public ClientHttpResponse intercept(HttpRequest req, byte[] body, ClientHttpRequestExecution ex) throws IOException {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            violations.increment();
            log.warn("Remote call to {} inside transaction {}", req.getURI().getHost(),
                     TransactionSynchronizationManager.getCurrentTransactionName());
            // in tests: throw new IllegalStateException(...)
        }
        return ex.execute(req, body);
    }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep one transaction, add timeout and bulkhead | Small change; limits blast radius | Still holds a connection per in-flight payment; rollback cannot undo a charge anyway | Stop-gap during the incident |
| Short transactions + state machine + reconciliation | Hold time independent of the provider; honest handling of unknown outcomes | More states, a sweeper, idempotency with the provider | The default for any remote call with side effects |
| Asynchronous payment (outbox, worker, 202 to client) | Request path free of provider latency altogether | Client must poll or be notified; more moving parts | Slow or unreliable providers, high volume |
| Separate connection pool for payment flows | Other endpoints keep their connections | More total connections (S16); does not fix the cause | Isolation between workloads after the cause is fixed |
| Larger pool | Delays exhaustion by seconds | Uses database capacity; exhaustion still happens | Almost never |

### How the fix itself can fail

- Crash after step 1: order pending, provider never called. The sweeper's lookup returns "not found" and it can safely fail or re-attempt the charge with the same key.
- Crash or timeout after the provider charged: order pending or unknown while the customer has paid. Guardrail: lookup by idempotency key, provider webhooks handled idempotently, and an alert on attempts unresolved for more than a few minutes.
- A late success arrives after the order was marked failed and the cart released. Guardrail: the guarded transition (`where status = :from`) makes the race visible, and the policy for a late success (refund or revive) is decided up front (D30).
- The client retries `POST /orders` during the wait and creates a second order. Guardrail: an idempotency key on the API itself (S36, D31).
- Bulkhead rejections surface as errors to users during provider slowness. That is intended; return a clear, retryable error or a pending status.
- Open-session-in-view left on still pins a connection for lazy loads during rendering in some flows (S08); turn it off.
- The detector logs but nobody looks. Make the metric a release gate and throw in integration tests.

### Follow-ups

**1.** With default settings, when the transactional proxy begins the transaction, before the first line of the method runs, and it is returned after commit or rollback when the method exits. So the hold time is the full method duration: SQL plus the provider call plus any time spent waiting for locks. With open-session-in-view on, the session stays open through view rendering and lazy loads there take a connection again. Acquisition can be deferred to the first SQL statement by disabling auto-commit at the pool and telling Hibernate, or with `LazyConnectionDataSourceProxy`, but in this method the insert comes first, so the hold spans the HTTP call either way.

**2.** Split into "record intent" (transaction), "call" (none) and "record outcome" (transaction), as above. What is lost is atomicity between the database and the provider, which never existed: a rollback does not un-charge a card. What is exposed is the set of intermediate states. The process may stop between any two steps, and a timeout means the outcome is unknown. The remedies are an explicit status for every intermediate state, an idempotency key stored before the call so a repeat is safe, a reconciliation process that asks the provider and completes the transition, guarded transitions so concurrent actors cannot both win, and compensation (refund) for outcomes that arrive too late. Other readers now see `PENDING_PAYMENT` orders, so queries and user interfaces must treat that as a real state.

**3.** `leakDetectionThreshold` (0 = disabled; the lowest accepted value is 2,000 ms) makes HikariCP record the stack trace at checkout and, if the connection has not been returned within the threshold, log a warning containing `Apparent connection leak detected` with that stack. It tells you who borrowed the connection (here the frames lead through the transaction interceptor to `placeOrder`), not what the thread is doing now; a thread dump answers that. If the connection comes back later, HikariCP logs that the previously reported leak was returned, which distinguishes a long hold from a true leak. In production, set it a little above the longest legitimate transaction and treat every report as a defect; the overhead is one stack capture per checkout.

**4.** Layer them. On the remote call: connect and response timeouts well below the caller's own deadline, and a circuit breaker so a failing provider costs nothing after it opens (S34). On concurrency: a semaphore bulkhead on provider calls sized below both the connection pool and the worker thread pool, so payments cannot consume all of either. On the pool: `connectionTimeout` of 1–2 s so saturation fails fast and visibly. On the database: `statement_timeout`, `lock_timeout` and `idle_in_transaction_session_timeout`. On the edge: a request deadline and load shedding. Note that `@Transactional(timeout)` is not on this list as a protection against slow remote calls, because it only takes effect at the next statement.

**5.** At runtime, which is more reliable than static analysis because the call is often several layers below the annotation: an HTTP-client interceptor (and equivalents for gRPC, messaging and cache clients) that checks `TransactionSynchronizationManager.isActualTransactionActive()` and counts, logs or, in tests, throws. From telemetry: traces where a client span is nested inside a transaction span; the pool's usage-time histogram by endpoint; `idle in transaction` sessions sampled from `pg_stat_activity` with their last query. Statically: an architecture rule that classes with `@Transactional` methods do not depend on the remote-client packages, which is crude but catches new code. Then rank by hold time × call rate and fix the worst first.

### What a weak answer misses

- The capacity formula (pool ÷ hold time) and the two-stage spread: pool exhaustion, then thread exhaustion.
- That splitting the transaction creates intermediate and unknown states that need a state machine and reconciliation; "move the call outside" is half an answer.
- That a timeout from the provider is not a failure.
- That the transaction timeout does not interrupt a blocked HTTP call.
- A server-side guard (`idle_in_transaction_session_timeout`) and a runtime detector to keep the pattern from coming back.

Related: S08 (open-session-in-view holds), S16 (pool budget), S19 (nested acquisition), S21 (events and commits), S34 (resilience composition), S36 and D31 (idempotency), D27 (outbox), D30 (compensation), D12 (idle transactions), J29 (pool starvation).

---

## S18 — The transaction that did not roll back

### The 60-second answer

Declarative transactions in Spring are an interceptor in a proxy that wraps the bean. The interceptor begins or joins a transaction before the call, and decides commit or rollback from how the call ends. Each bug is one consequence. (a) A call from one method to another in the same object does not pass through the proxy, so the inner `@Transactional` did nothing; the outer method had no transaction, each repository call ran and committed in its own, and a later failure could not undo the earlier ones. (b) The default rule rolls back on `RuntimeException` and `Error` only; a checked exception is treated as a normal business outcome and the transaction commits. (c) The repository call ran inside its own transactional proxy, participating in the outer transaction; when it threw, that inner interceptor marked the shared transaction rollback-only. Catching the exception in the outer method does not clear the mark, so when the outer interceptor tried to commit, the transaction manager rolled back and raised `UnexpectedRollbackException` to say that the caller asked for a commit and did not get one. The fixes follow: call through a bean boundary or use `TransactionTemplate`, declare rollback rules deliberately, and do not swallow exceptions inside a transaction that you expect to commit.

### Mechanism from first principles

```
caller --> [ proxy ] --------------------------------------------> target bean
            TransactionInterceptor.invoke():
              1. read @Transactional attributes for this method
              2. txManager.getTransaction(def)      begin, or join the one bound to this thread
              3. invoke target method  --------------------------> orderService.place()
              4a. returned normally        -> commit (if this interceptor started the transaction)
              4b. threw, rule says rollback-> rollback if it started it; else mark rollback-only
              4c. threw, rule says commit  -> commit, then rethrow
```

The proxy is either a JDK dynamic proxy (implements the bean's interfaces) or a CGLIB subclass (overrides the bean's methods); Spring Boot uses CGLIB by default. The transaction itself is bound to the current thread through `TransactionSynchronizationManager`: the connection and, for JPA, the `EntityManager` are stored in thread-locals, which is how a repository called deep inside finds "the current transaction".

Case (a):

```java
@Service
class ImportService {
    public void importAll(List<Row> rows) {          // no @Transactional
        for (Row r : rows) importOne(r);             // this.importOne(...): not through the proxy
    }
    @Transactional
    public void importOne(Row r) {
        repoA.save(a(r));                            // repository's own transaction: commits here
        repoB.save(b(r));                            // throws -> only this statement is rolled back
    }
}
```

The annotation on `importOne` is never consulted. The only transactional proxies in play are the Spring Data repositories, whose `save` is itself `@Transactional`; with no outer transaction each `save` begins and commits its own. Partial data is the inevitable result.

Case (b). The rule comes from the EJB convention: a checked exception is part of the method's contract, an alternative result the caller is expected to handle (insufficient funds), so the work done so far may be valid; an unchecked exception is an unexpected failure, so the state is suspect. The interceptor therefore commits and rethrows the `IOException`.

Case (c), with two interceptors around one physical transaction:

```
outer proxy: begin TX (new)                                    isNewTransaction = true
  outer method
    try {
      repo proxy: join TX                                      isNewTransaction = false
        repository method throws DataIntegrityViolationException
      repo proxy: exception matches rollback rule; not my transaction to roll back
                  -> setRollbackOnly() on the shared transaction
    } catch (Exception e) { log.warn(...); }                   swallowed
  outer method returns normally
outer proxy: commit() -> manager sees rollback-only -> ROLLBACK -> throws UnexpectedRollbackException
```

Three independent layers agree that this transaction is dead. Spring marked it. The JPA provider marks the transaction for rollback on most persistence exceptions, and the persistence context is in an undefined state afterwards. And PostgreSQL itself refuses further statements after an error ("current transaction is aborted, commands ignored until end of transaction block"). So even code with no inner proxy cannot simply catch and continue.

### Diagnosis

1. Turn on transaction logging in a test or on one instance:

```properties
logging.level.org.springframework.transaction.interceptor=TRACE
logging.level.org.springframework.orm.jpa.JpaTransactionManager=DEBUG
```

A working boundary logs `Getting transaction for [com.example.ImportService.importOne]` and `Creating new transaction with name [...]`. In case (a) those lines are absent for `importOne` and you see one `Creating new transaction with name [org.springframework.data.jpa.repository.support.SimpleJpaRepository.save]` per save. In case (c) you see `Participating in existing transaction` followed by `Participating transaction failed - marking existing transaction as rollback-only`.

2. Read the stack trace of any exception thrown inside the method. Between the caller's frame and the target method there should be proxy frames (`CglibAopProxy`, `ReflectiveMethodInvocation`, `TransactionInterceptor.invoke`). If the caller's frame is directly above the target's, the call was not intercepted.

3. Ask the runtime, in a debugger or a temporary assertion: `TransactionSynchronizationManager.isActualTransactionActive()` and `getCurrentTransactionName()` at the first line of the method. For (a) the answer is `false`.

4. For (b): the log shows `Completing transaction for [...] after exception: java.io.IOException` followed by a commit rather than a rollback; rows are present after an error response.

5. For (c): the `UnexpectedRollbackException` message is "Transaction silently rolled back because it has been marked as rollback-only" (wording varies by transaction manager). Its stack trace points at the commit in the outer proxy, which is not where the cause is; search earlier in the log for the swallowed exception.

6. Check what is not proxied at all: `AopUtils.isAopProxy(bean)`; methods that are `private` or `final`; calls made from constructors or `@PostConstruct`; and work handed to another thread.

### Fix

Case (a): make the boundary explicit. Either put the transaction where the unit of work actually is, or route the call through a bean.

```java
@Service
class ImportService {
    private final RowImporter importer;              // separate bean: calls go through its proxy
    public ImportReport importAll(List<Row> rows) {
        ImportReport report = new ImportReport();
        for (Row r : rows) {
            try { importer.importOne(r); report.ok(r); }
            catch (DataAccessException e) { report.failed(r, e); }   // per-row transaction already rolled back
        }
        return report;
    }
}

@Service
class RowImporter {
    @Transactional
    public void importOne(Row r) { repoA.save(a(r)); repoB.save(b(r)); }
}
```

or programmatically, which removes the proxy question entirely:

```java
@Service
class ImportService {
    private final TransactionTemplate tx;            // new TransactionTemplate(transactionManager)
    public void importAll(List<Row> rows) {
        for (Row r : rows) tx.executeWithoutResult(status -> { repoA.save(a(r)); repoB.save(b(r)); });
    }
}
```

Case (b): state the rule.

```java
@Transactional(rollbackFor = Exception.class)
public void importFile(Path p) throws IOException { ... }
```

Spring Framework 6.2 added a global switch on `@EnableTransactionManagement` (`rollbackOn = RollbackOn.ALL_EXCEPTIONS`); verify it for your version. A composed annotation gives the same result on any version and can be enforced by an architecture rule:

```java
@Target({ElementType.TYPE, ElementType.METHOD}) @Retention(RetentionPolicy.RUNTIME)
@Transactional(rollbackFor = Exception.class)
public @interface Tx {}
```

Case (c): decide whether the inner failure is fatal to the unit of work.

```java
// Fatal: do not catch. Let it propagate and roll back; translate at the boundary.

// Not fatal and avoidable: test instead of catching.
if (!couponRepo.existsByCodeAndOrderId(code, orderId)) couponRepo.save(new CouponUse(code, orderId));

// Not fatal and not avoidable: isolate it OUTSIDE the main transaction, after it.
Order order = tx.execute(s -> orderService.place(cmd));            // commits
try { loyaltyService.award(order.getId()); }                        // its own transaction
catch (RuntimeException e) { log.warn("loyalty award failed for {}", order.getId(), e); retryQueue.add(order.getId()); }
```

`Propagation.REQUIRES_NEW` on the optional step also isolates it, at the price of a second connection per thread (S19). `noRollbackFor` exists but only changes Spring's rule; it does not repair a broken persistence context or an aborted database transaction.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Split into another bean | Keeps the declarative style; boundary visible in the type structure | More classes; still relies on proxies | Default for (a) |
| `TransactionTemplate` | Boundary is ordinary code: visible, testable, works for private methods and lambdas | Some verbosity; easy to nest by accident | Fine-grained or conditional boundaries, loops with per-item transactions |
| Self-injection / `AopContext.currentProxy()` | Minimal code movement | Obscure; couples business code to proxy mechanics; lazy self-reference needed | Avoid |
| AspectJ weaving | Self-invocation and private methods are advised | Build or agent setup (compile-time or load-time weaving), different debugging experience | Codebases that already weave, or cannot restructure |
| `rollbackFor = Exception.class` everywhere | Removes the checked-exception surprise | Loses the "commit on business exception" option unless re-declared | Most teams; make it the house default |
| `REQUIRES_NEW` for optional steps | Inner failure cannot poison the outer | Extra connection, deadlock risk, inner commits even if outer rolls back | Rarely; prefer sequencing after commit |

### How the fix itself can fail

- Moving `@Transactional` up to the caller makes one large transaction around a loop of 100,000 rows (S22), or around a remote call (S17). Choose the unit of work first.
- A per-row transaction changes failure semantics: a file is now partially imported by design. That must be reported and re-runnable (idempotent rows).
- `rollbackFor = Exception.class` on a method whose callers relied on commit-on-checked-exception silently changes behaviour; search for such uses before changing a global default.
- `TransactionTemplate` inside an existing transaction participates in it by default; a "new transaction per item" loop called from a transactional caller is one big transaction again. Set the propagation on the template explicitly when it matters, and assert the expectation in tests.
- AspectJ mode with weaving misconfigured means no advice at all, with no error. Add a startup self-check that a known method is transactional.
- `final` classes or methods (Kotlin without the Spring compiler plugin) cannot be overridden by a CGLIB proxy: the advice is skipped for those methods.

### Follow-ups

**1.** At startup an infrastructure bean post-processor finds beans with transactional methods and replaces each with a proxy holding a `TransactionInterceptor`. Calls through the proxy are advised. What bypasses it: self-invocation (`this.method()`); `private` methods always, and non-public methods on interface-based proxies (Spring 6 honours the annotation on `protected` and package-visible methods with class-based proxies; earlier versions required `public`); `final` methods with CGLIB; calls made during construction or `@PostConstruct`, before the proxy exists; objects created with `new` instead of obtained from the container; and work on another thread (`@Async`, executors, parallel streams), because the transaction is thread-bound and does not travel.

**2.** Roll back on `RuntimeException` and `Error`; commit on checked exceptions. The reasoning is inherited from EJB: checked exceptions model expected alternative outcomes that are part of the contract, unchecked ones model failures. Override with `rollbackFor` / `noRollbackFor` (or the class-name variants), on the annotation or a composed annotation. Note two practical points: Spring translates persistence exceptions to unchecked `DataAccessException`, so data-access failures do roll back by default; and languages without checked exceptions (Kotlin) can throw checked Java exceptions that are then committed, which surprises people.

**3.** Rollback-only is a flag on the physical transaction meaning "the only permitted outcome is rollback". It exists because several logical scopes share one physical transaction and an inner scope cannot roll back just its part. In case (c) the repository's own transactional interceptor set it: the repository method participated in the outer transaction, threw an exception matching the rollback rule, and since that interceptor had not started the transaction it marked it instead of rolling back. (The JPA provider marks its transaction too.) The outer interceptor then called commit; the manager honoured the flag, rolled back and threw `UnexpectedRollbackException` so the caller is not told a commit succeeded. Code can also set it deliberately with `TransactionAspectSupport.currentTransactionStatus().setRollbackOnly()` or `status.setRollbackOnly()` in a template.

**4.** `TransactionTemplate` (or `TransactionalOperator` for reactive code) for explicit programmatic boundaries, which is often clearer than annotations for loops, conditional transactions and code that mixes remote calls with database work. AspectJ mode (`@EnableTransactionManagement(mode = AdviceMode.ASPECTJ)` with the Spring aspects woven at compile time or load time), which modifies the class itself so self-invocation and private methods are covered. Restructuring so the transactional method lives in a different bean. Each has a cost: verbosity, build complexity or more classes. What I would not do is rely on self-injection tricks.

**5.** Against the real database engine (Testcontainers), and without a test-managed transaction around the test. `@Transactional` on a test class wraps everything in one transaction that is rolled back at the end, which hides exactly these bugs: missing boundaries look fine because the test supplies one, nothing is flushed so constraints never fire, after-commit hooks never run and `REQUIRES_NEW` behaves differently. So: let the code under test own its transactions, assert through a separate connection (`JdbcTemplate`) what is committed, and clean up by truncating. Write the three regressions explicitly: failure midway leaves zero rows; a checked exception leaves zero rows; a swallowed inner failure produces the intended outcome. Add a helper bean that records `isActualTransactionActive()` to assert that a boundary exists where the design says. In-memory substitutes differ in locking and error behaviour, so they do not count.

### What a weak answer misses

- Why (a) committed partial data: the repositories' own per-call transactions, not "no transaction at all".
- That the inner interceptor of a participating method sets rollback-only, and that catching the exception cannot undo it.
- That the JPA provider and the database independently consider the transaction dead after an error.
- Thread-boundness: `@Async` and executors do not carry the transaction.
- That transactional tests hide transactional bugs.

Related: S12 (same proxy rule for caching), S17 (transaction scope versus remote calls), S19 (propagation and connections), S20 (read-only and routing), S21 (events and commit phases), S22 (long transactions), D10 (retrying failed transactions).

---

## S19 — `REQUIRES_NEW` deadlocked the pool

### The 60-second answer

`REQUIRES_NEW` suspends the current transaction and starts another one on a second connection, while the first connection stays checked out. So each request thread needs two connections at the same moment. With 10 threads and a pool of 10, all ten take their first connection, all ten ask for a second, and nobody can ever return one: a resource deadlock inside the application, which the database cannot see because from its side there are just ten idle sessions. The second hang is the same structure seen from the database: the inner transaction is a different session, so it has to wait for locks held by the outer transaction, and the outer transaction cannot finish until the inner call returns. The database's deadlock detector finds no cycle, because half of the cycle is a Java thread. The pool-sizing formula (threads × (connections per thread − 1) + 1 = 11 here) avoids the first hang and is a poor fix: it ties correctness to a thread count, doubles connection use, and does nothing for the second hang. The proper design never holds two connections on one thread: write the audit record in its own short transaction before and after the business transaction, or hand it to a durable log, depending on what the audit must prove.

### Mechanism from first principles

What the transaction manager does for `REQUIRES_NEW` when a transaction already exists:

```
thread T1
  outer proxy:  begin TX-A            -> pool.getConnection()  = C1      (bound to the thread)
    business SQL on C1
    audit proxy (REQUIRES_NEW):
        suspend TX-A                  -> unbind C1 from the thread; C1 stays checked out, mid-transaction
        begin TX-B                    -> pool.getConnection()  = C2      <-- needs a second connection
        INSERT audit on C2; COMMIT    -> C2 returned
        resume TX-A                   -> rebind C1
    more business SQL on C1
  outer proxy:  COMMIT                -> C1 returned
```

Hang 1, pool starvation:

```
pool size 10, request threads 10

T1..T10: each holds C1..C10 (outer transactions)          pool: 0 free
T1..T10: each calls getConnection() for the audit         10 waiters, 0 connections can ever be returned
... 30 s (connectionTimeout) ...
all ten fail: "HikariPool-1 - Connection is not available, request timed out after 30000ms"
outer transactions roll back, connections return, the next ten requests do the same
```

It needs only as many concurrent requests as there are connections, so it appears "under load" and never in a single-user test. During the 30 s the service is completely stalled; then it emits a burst of errors and stalls again.

The no-deadlock condition is the pigeonhole argument. If each of Tn threads may hold up to Cm connections at once, the worst case is every thread holding Cm − 1 and wanting one more. One spare connection lets one thread finish and release:

```
pool size ≥ Tn × (Cm − 1) + 1  =  10 × (2 − 1) + 1  =  11
```

Hang 2, self-blocking across two sessions:

```
session A (C1, outer)                         session B (C2, inner audit)            Java thread T1
UPDATE account SET ... WHERE id = 7
  (row lock on account 7 held)
                                              INSERT INTO audit ...;
                                              UPDATE account SET last_audit_at = now()
                                                WHERE id = 7
                                              -> waits for A's row lock               blocked in executeUpdate on C2
(idle in transaction: waiting for T1)                                                 cannot resume A until B returns
```

The wait graph is B → A (in the database) and A → T1 → B (in the JVM). The database sees only the first edge; A is not waiting for any lock, it is idle. No deadlock is declared. The hang lasts until a lock timeout fires, if one is configured; PostgreSQL's `lock_timeout` is off by default, so it can last until the statement or socket timeout, or indefinitely.

The inner statement does not have to update the same row for this to occur. Other triggers: a foreign-key check from the audit row to a parent row on which the outer transaction holds a conflicting lock (in MySQL/InnoDB the check takes a shared lock on the parent, which conflicts with the outer's exclusive lock from any update; in PostgreSQL an ordinary non-key update of the parent does not conflict, but `SELECT ... FOR UPDATE`, a delete or a key update does); a unique-index entry that the outer transaction has inserted but not committed; or a counter or sequence-table row both touch. There is also a visibility problem without any lock: the inner transaction cannot see the outer's uncommitted rows, so an audit row that references an order inserted by the outer transaction fails its foreign-key check or reads nothing.

### Diagnosis

Hang 1:

1. Pool metrics: `hikaricp.connections.active` = 10, `idle` = 0, `pending` = 10, flat for 30 s, then a step in `hikaricp.connections.timeout`.

2. Thread dump (`jcmd <pid> Thread.print`). Every request thread has the same stack, and the stack contains two transaction interceptors:

```
"http-nio-8080-exec-3" TIMED_WAITING
   at com.zaxxer.hikari.util.ConcurrentBag.borrow
   at com.zaxxer.hikari.pool.HikariPool.getConnection
   ...
   at org.springframework.orm.jpa.JpaTransactionManager.doBegin
   at org.springframework.transaction.support.AbstractPlatformTransactionManager.handleExistingTransaction
   at org.springframework.transaction.interceptor.TransactionInterceptor.invoke      <- inner (REQUIRES_NEW)
   at com.example.audit.AuditLogger$$SpringCGLIB$$0.log
   at com.example.account.TransferService.transfer
   at org.springframework.transaction.interceptor.TransactionInterceptor.invoke      <- outer
```

`handleExistingTransaction` followed by `doBegin` followed by a pool wait is the signature: a thread that already has a transaction is asking for another connection.

3. Database: ten sessions `idle in transaction`, none waiting on anything. With transaction logging at `DEBUG`: `Suspending current transaction, creating new transaction with name [com.example.audit.AuditLogger.log]`.

Hang 2:

```sql
SELECT blocked.pid   AS blocked_pid,  left(blocked.query, 50)  AS blocked_query,
       blocker.pid   AS blocker_pid,  blocker.state            AS blocker_state,
       left(blocker.query, 50) AS blocker_last_query,
       blocked.client_addr = blocker.client_addr AS same_pod
FROM pg_stat_activity blocked
JOIN pg_stat_activity blocker ON blocker.pid = ANY (pg_blocking_pids(blocked.pid))
WHERE blocked.wait_event_type = 'Lock';
```

Right hypothesis: the blocked query is the audit statement; the blocker is `idle in transaction` with the business update as its last query; both come from the same pod. A blocker that is idle and belongs to the same request is a self-block. The thread dump shows the thread inside `executeUpdate` on the audit path with the outer interceptor below it.

### Fix

Immediate mitigation: remove the nested acquisition from the hot path (make the audit call participate in the outer transaction, or disable it by flag) if losing audit-on-rollback is tolerable for a day; if not, raise the pool to satisfy the formula for the real thread count as a temporary measure, and add timeouts so hangs become errors:

```yaml
spring.datasource.hikari:
  maximum-pool-size: 21        # only if request concurrency is capped at 20: 20 × (2 − 1) + 1
  connection-timeout: 2000
```

```sql
ALTER ROLE app SET lock_timeout = '3s';
```

Durable fix. First decide what the audit is for; the two meanings need different mechanisms.

| Audit requirement | Must survive rollback? | Mechanism |
|---|---|---|
| "What changed": a record of committed business changes | No. It must commit or roll back with the change | Insert the audit row in the same transaction, or derive it from change data capture (CDC) |
| "Who tried what": attempts, including denied and failed ones | Yes | Separate short transactions before and after the business transaction, or a durable log outside the database |

For attempts, sequence the transactions on the thread so that only one connection is ever held:

```java
@Service
class TransferFacade {                                   // not transactional
    private final AuditTrail audit;
    private final TransferService transfers;

    public Receipt transfer(TransferCommand cmd) {
        long auditId = audit.attempt(cmd.actor(), "TRANSFER", cmd.summary());   // TX 1: commit, connection returned
        try {
            Receipt r = transfers.transfer(cmd);                                // TX 2: the business transaction
            audit.outcome(auditId, "SUCCEEDED", null);                          // TX 3
            return r;
        } catch (RuntimeException e) {
            audit.outcome(auditId, "FAILED", e.getClass().getSimpleName());     // TX 3: after the rollback has completed
            throw e;
        }
    }
}

@Service
class AuditTrail {
    @Transactional(propagation = Propagation.NEVER)      // fails immediately if called inside a transaction
    public long attempt(String actor, String action, String summary) {
        return tx.execute(s -> auditRepo.insertAttempt(actor, action, summary));
    }
    @Transactional(propagation = Propagation.NEVER)
    public void outcome(long id, String outcome, String reason) {
        tx.executeWithoutResult(s -> auditRepo.recordOutcome(id, outcome, reason));
    }
}
```

`Propagation.NEVER` is the guardrail: if someone later calls the audit from inside a transaction, the result is an `IllegalTransactionStateException` in the first test, not a deadlock under load. An attempt row with no outcome means the process died in between, which is itself accurate audit information; a sweeper can mark such rows `UNKNOWN`.

If audit volume or latency makes three transactions per request unattractive, send the audit event to a durable log from the same outer layer:

```java
long seq = auditLog.append(AuditEvent.attempt(cmd));     // Kafka producer with acks=all and idempotence, waited on
try { ...business transaction... ; auditLog.append(AuditEvent.succeeded(seq)); }
catch (RuntimeException e) { auditLog.append(AuditEvent.failed(seq, e)); throw e; }
```

and let a consumer write the audit store. For "what changed" audits, prefer CDC from the write-ahead log or database triggers: they cannot be bypassed by application code and they are atomic with the change by construction.

What not to do: move the insert into `@TransactionalEventListener(phase = AFTER_COMPLETION)` with `REQUIRES_NEW` and consider it solved. That listener runs before the completed transaction's connection has been released, so the thread still needs two connections.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Larger pool per the formula | No code change; removes hang 1 | Correct only for a fixed thread count; twice the connections (S16); hang 2 remains | Stop-gap |
| Audit in the same transaction | Atomic with the change; one connection | Lost on rollback | Change history |
| Sequenced short transactions (attempt, work, outcome) | Survives rollback; one connection at a time; simple | Two extra commits per request; outcome can be missing after a crash | Security and compliance audit of attempts at moderate volume |
| Durable log (Kafka, append-only file shipped by an agent) | Off the database path; high volume | Another system whose availability gates requests if you wait for acknowledgement; eventual visibility | High volume, central audit pipeline |
| In-memory queue + asynchronous writer | Fastest | Loses records on crash; unacceptable for real audit | Diagnostics, not audit |
| CDC or triggers | Cannot be bypassed; atomic | Sees only committed changes; no failed attempts; needs actor context passed to the database | Regulatory change history |
| Separate pool for audit with `REQUIRES_NEW` | Removes hang 1 without a formula | More connections; hang 2 and visibility issues remain | Rarely |

### How the fix itself can fail

- The attempt write fails (database down): should the business operation proceed? For security audit, fail closed; for analytics, proceed. Decide explicitly and code it.
- The outcome write fails after a successful business commit. The operation happened; do not turn it into an error for the user. Leave the attempt open for the sweeper and alert.
- With open-session-in-view or a caller that is already transactional, `NEVER` throws on every call. That is the guardrail working; the fix is to move the facade outward, not to relax the propagation.
- Waiting for a Kafka acknowledgement makes the broker a hard dependency of every request. Guardrail: timeout plus a local durable spool, or accept the dependency consciously.
- Three commits per request increase write-ahead-log flushes. Guardrail: batch outcomes asynchronously if latency matters, keeping the attempt synchronous.
- The formula-based pool is silently invalidated when someone enables virtual threads or raises the thread count (S06, J02). If you keep it, put a semaphore of size Tn around the code path so the assumption is enforced.

### Follow-ups

**1.** One plus the depth of independent transactions open on its stack. Each `REQUIRES_NEW` that is entered while another transaction is active adds a connection, and they nest: an outer transaction, an audit in `REQUIRES_NEW`, and an ID allocator or outbox writer in `REQUIRES_NEW` called from the audit make three. Other sources of extra connections on one thread: `NOT_SUPPORTED` suspends the transaction (keeping its connection) and any data access inside takes another; a second `DataSource` or pool; code that calls `dataSource.getConnection()` directly; and some table-based ID generators that do their work on a separate connection. `NESTED` and plain `REQUIRED` add none. The audit of a codebase for this is a search for `REQUIRES_NEW` and `NOT_SUPPORTED` plus the thread dump signature above.

**2.** HikariCP's rule: pool size = Tn × (Cm − 1) + 1, where Tn is the maximum number of threads that can be in that code at once and Cm the maximum connections one thread holds simultaneously. Here 10 × 1 + 1 = 11. It guarantees that at least one thread can always obtain its last connection, finish and release. It is a poor fix because Tn is rarely a real bound (Tomcat defaults to 200 threads; virtual threads have none; schedulers and listeners add more), Cm is a property of the deepest call path and changes with the next commit, it guarantees absence of deadlock but not throughput (ten threads can still be queued behind one connection), it multiplies connection use across a fleet that is short of connections already, and it leaves the lock self-blocking untouched.

**3.** `REQUIRES_NEW`: a second connection, so a second database session with its own transaction ID and snapshot. It cannot see the outer transaction's uncommitted changes, it competes with the outer transaction for locks like any stranger, and its commit is final regardless of what the outer does later. `NESTED`: the same connection and the same top-level transaction; Spring issues `SAVEPOINT`, and on failure `ROLLBACK TO SAVEPOINT`. The nested scope sees everything the outer did, shares its locks, and its work becomes durable only if the outer transaction commits. So `NESTED` gives partial rollback, not independent commit, and cannot make an audit row survive an outer rollback. With JPA there is a further limit: `JpaTransactionManager` supports savepoints only for JDBC access sharing the connection, its `nestedTransactionAllowed` flag defaults to false, and the persistence context is not rolled back to the savepoint, so JPA code should not be expected to take part in nested transactions. In PostgreSQL, heavy use of savepoints also has a performance cliff when a transaction accumulates many subtransactions.

**4.** Because to the database they are unrelated sessions. The outer session holds locks (rows it updated or selected for update, uncommitted unique-index entries, parent rows referenced by foreign keys) until it commits. The inner session requests something that conflicts and waits. The outer cannot commit because its thread is the one waiting for the inner statement to return. The cycle passes through the application, so the database's deadlock detection, which looks only at lock waits between sessions, finds nothing to break. It ends with a lock or statement timeout if one is set. The related non-blocking failure is invisibility: the inner session cannot read rows the outer has inserted but not committed.

**5.** Start from the requirement. For change history, write the audit in the same transaction or generate it from CDC or triggers, so it is exactly as committed as the data. For attempts that must be recorded even when the operation fails: record an attempt in its own transaction before the business transaction starts and the outcome after it has completely finished, in an outer non-transactional layer, so that the thread holds one connection at a time; or append to a durable log (acknowledged Kafka write, or a local append-only file collected by an agent) and load the audit store asynchronously. In both cases make audit records immutable, carry a correlation ID, and treat "attempt without outcome" as a valid, queryable state. Enforce "audit is never called inside a transaction" mechanically with `Propagation.NEVER`.

### What a weak answer misses

- That hang 1 is a deadlock on the pool, invisible to the database, that needs concurrency equal to the pool size to appear.
- That hang 2 is undetectable by the database because part of the wait cycle is a Java thread.
- That `NESTED` cannot satisfy "survive rollback", and its limits under JPA.
- That after-completion listeners still hold the first connection.
- The distinction between auditing committed changes and auditing attempts.

Related: S16 (connection budget), S17 (hold time), S18 (propagation and proxies), S21 (transaction phases and listeners), S06 and J02 (thread counts with virtual threads), J29 (pool deadlock without locks), D11 (deadlocks), D12 (idle-in-transaction sessions), D27 (outbox and CDC).

---

## S20 — Read-only transactions routed to replicas return stale data

### The 60-second answer

A routing `DataSource` chooses its target at the instant `getConnection()` is called. With Spring's transaction managers that instant is inside transaction begin, before the transaction's read-only flag has been published to the thread, so a router that asks "is the current transaction read-only?" hears "no" and picks the primary. Wrapping the router in `LazyConnectionDataSourceProxy` postpones the physical `getConnection()` to the first SQL statement, by which time the flag is set. The remaining "read-only method hit the primary" cases are propagation: a read-only method called inside a read-write transaction joins that transaction and its connection, and self-invoked or non-transactional reads have no flag at all. The 404 after create is replication lag: 100 ms is longer than the gap between a write and the client's follow-up read. Correct routing therefore needs two things beyond the lazy proxy: an explicit statement, per use case, of whether stale reads are acceptable (do not infer it from `readOnly`), and a read-your-writes mechanism, such as pinning a client to the primary for a short window after it writes or comparing replication positions. Finally, replicas whose lag exceeds a threshold must be removed from rotation, with a bounded fallback to the primary.

### Mechanism from first principles

Order of events when a `@Transactional(readOnly = true)` method is called and no transaction exists:

```
TransactionInterceptor
  AbstractPlatformTransactionManager.getTransaction(def)
    startTransaction
      doBegin(...)                       <- obtains the JDBC connection (directly, or via the JPA dialect)
          dataSource.getConnection()     <- AbstractRoutingDataSource.determineCurrentLookupKey() runs HERE
          con.setReadOnly(true), con.setAutoCommit(false)
      prepareSynchronization(...)        <- TransactionSynchronizationManager.setCurrentTransactionReadOnly(true)
                                            happens HERE, after the connection was chosen
  invoke the method
```

So `TransactionSynchronizationManager.isCurrentTransactionReadOnly()` is still `false` inside `determineCurrentLookupKey()`, and every transaction goes to the primary. With the lazy proxy:

```
doBegin:  proxy.getConnection()          -> returns a placeholder; records setReadOnly(true), setAutoCommit(false)
prepareSynchronization                   -> read-only flag now visible on the thread
method body: first SQL statement         -> placeholder asks the router for a real connection NOW
                                            determineCurrentLookupKey() sees readOnly = true -> REPLICA
                                            recorded settings are applied to the real connection
```

A side benefit: transactions that never execute SQL never take a connection.

Why some read-only methods still reach the primary:

| Situation | Why |
|---|---|
| Read-only method called from a read-write transactional method | Default propagation `REQUIRED` joins the existing transaction; its connection (primary) is already bound. The inner `readOnly` is ignored |
| Self-invocation, or a private method | No proxy, no transaction attributes (S18) |
| Lazy loading during view rendering (open-session-in-view), or repository calls outside any transaction | No transaction is active when the query runs, so the flag is false |
| Router without the lazy proxy | Decision taken before the flag is set |

The first row is the correct behaviour for consistency: a read inside a writing transaction must see that transaction's own uncommitted changes, which exist only on the primary connection.

The stale read. Asynchronous replication ships write-ahead-log records after commit; the replica applies them some time later.

```
t = 0 ms     POST /items      primary: INSERT, COMMIT            -> 201, Location: /items/42
t = 15 ms    GET /items/42    read-only -> replica               -> row not applied yet -> 404
t = 100 ms   replica applies the INSERT
```

The client's round trip (5–30 ms inside a data centre) is shorter than typical lag (100 ms), so this is not an edge case: nearly every immediate read-after-write that goes to a replica misses. Lag is also not constant; under write bursts or a long query on the replica it reaches seconds or minutes (D16).

### Diagnosis

1. Make routing observable. In `determineCurrentLookupKey()` increment a counter tagged with the chosen target and the transaction name (`TransactionSynchronizationManager.getCurrentTransactionName()`), and log at `DEBUG`. Expect, before the fix, 100% primary. After adding the lazy proxy, list the transaction names that are read-only by annotation but still land on the primary: those are the propagation cases.

2. Verify from the database side, independent of the application's belief. Give each pool a distinct `ApplicationName` in the JDBC URL and check where sessions are:

```sql
-- on each node
SELECT pg_is_in_recovery() AS is_replica, application_name, count(*)
FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1, 2;
```

A quick check from code in a test: run `select pg_is_in_recovery()` inside a read-only method and assert `true`.

3. Find joins: with `logging.level.org.springframework.orm.jpa.JpaTransactionManager=DEBUG`, a read-only method that logs `Participating in existing transaction` is running on the outer transaction's connection.

4. Measure lag, from the primary and from the replica:

```sql
-- primary
SELECT application_name, state, replay_lag,
       pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS replay_bytes_behind
FROM pg_stat_replication;

-- replica
SELECT now() - pg_last_xact_replay_timestamp() AS apparent_lag,
       pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() AS caught_up;
```

The timestamp difference grows when the primary is idle (nothing to replay), so use it together with the LSN comparison or a heartbeat row written every second.

5. Reproduce the 404: create, then immediately read in a loop with timestamps; the first success time is the lag experienced by clients. Correlate 404s on recently created IDs (compare with `created_at`) to size the problem in production.

### Fix

Immediate mitigation: route the affected read path to the primary (mark it not read-only, or use the explicit annotation below with primary), and for create-then-fetch return the created representation in the `POST` response so the client has no reason to read at once.

Durable fix 1: correct routing mechanics.

```java
enum Target { PRIMARY, REPLICA }

class ReplicaRoutingDataSource extends AbstractRoutingDataSource {
    private final ReplicaHealth health;
    private final Counter toPrimary, toReplica;

    @Override
    protected Object determineCurrentLookupKey() {
        boolean replicaAllowed =
               TransactionSynchronizationManager.isCurrentTransactionReadOnly()
            && ReadConsistency.current() == ReadConsistency.STALE_OK       // explicit, set by an annotation/aspect
            && !RecentWrites.currentCallerMustReadPrimary()                // read-your-writes pin
            && health.replicaUsable();                                     // lag below threshold
        (replicaAllowed ? toReplica : toPrimary).increment();
        return replicaAllowed ? Target.REPLICA : Target.PRIMARY;
    }
}

@Configuration
class DataSourceConfig {
    @Bean @ConfigurationProperties("app.datasource.primary")
    HikariDataSource primaryDataSource() { return new HikariDataSource(); }

    @Bean @ConfigurationProperties("app.datasource.replica")
    HikariDataSource replicaDataSource() { return new HikariDataSource(); }    // set readOnly=true on this pool

    @Bean @Primary
    DataSource dataSource(HikariDataSource primaryDataSource, HikariDataSource replicaDataSource, ReplicaHealth health, MeterRegistry reg) {
        ReplicaRoutingDataSource routing = new ReplicaRoutingDataSource(health, reg);
        routing.setTargetDataSources(Map.of(Target.PRIMARY, primaryDataSource, Target.REPLICA, replicaDataSource));
        routing.setDefaultTargetDataSource(primaryDataSource);
        routing.afterPropertiesSet();
        return new LazyConnectionDataSourceProxy(routing);       // must be the DataSource the transaction manager uses
    }
}
```

For the simple two-target case without extra conditions, `LazyConnectionDataSourceProxy` itself accepts a second target for read-only transactions (`setReadOnlyDataSource`, Spring Framework 6.1.2+), which removes the custom router. Also turn off open-session-in-view so reads do not happen outside transactions, and enable `validateExistingTransaction` on the transaction manager in tests so that a read-write method joining a read-only transaction fails loudly instead of silently running on a replica.

Durable fix 2: make staleness an explicit contract.

```java
@Target(ElementType.METHOD) @Retention(RetentionPolicy.RUNTIME)
@Transactional(readOnly = true)
public @interface ReplicaRead { }          // "this use case tolerates data up to N seconds old"

@ReplicaRead
public Page<ProductRow> browseCatalogue(...) { ... }

@Transactional(readOnly = true)            // read-only optimisations, but fresh: stays on the primary
public OrderView getOrderForCheckout(long id) { ... }
```

An aspect ordered before the transaction advice sets `ReadConsistency.STALE_OK` for `@ReplicaRead` methods and clears it afterwards.

Durable fix 3: read-your-writes. The simplest robust version pins a caller to the primary for a window after a write:

```java
@Component
class RecentWriteTracker implements TransactionSynchronization {            // registered when a read-write tx begins
    @Override public void afterCommit() {
        String caller = CallerContext.id();                                 // user or session id
        redis.opsForValue().set("rw:" + caller, "1", Duration.ofSeconds(5)); // window >> typical lag; bounded
    }
}
// RecentWrites.currentCallerMustReadPrimary(): true if the key exists (or a signed cookie carries a recent timestamp)
```

The stricter version uses replication positions: after commit capture `pg_current_wal_lsn()` on the primary, return it to the client as an opaque token (header or cookie), and on a later read use a replica only if its `pg_last_wal_replay_lsn()` is at or beyond the token, otherwise the primary. That is exact rather than time-based, at the cost of one extra cheap query and a token to carry.

Durable fix 4: lag-aware health.

```java
@Component
class ReplicaHealth {
    private volatile boolean usable = false;
    private int good = 0;

    @Scheduled(fixedDelay = 1000)
    void probe() {
        try {
            Double lagSeconds = replicaJdbc.queryForObject(                                       // primary updates ts every second
                "select extract(epoch from now() - ts)::float8 from replication_heartbeat where id = 1", Double.class);
            if (lagSeconds == null || lagSeconds > 2.0) { usable = false; good = 0; }
            else if (++good >= 5) usable = true;                                                 // hysteresis: 5 good probes
        } catch (DataAccessException e) { usable = false; good = 0; }
    }
    boolean replicaUsable() { return usable; }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Route by `readOnly` alone | No new concepts | Conflates "does not write" with "may be stale"; surprises like the 404 | Never as the only rule |
| Explicit `@ReplicaRead` per use case | Staleness is a reviewed decision | Annotation discipline; fewer reads offloaded at first | Default |
| Pin to primary for N seconds after a write | Simple read-your-writes per caller | Time-based guess; extra primary load from active writers; needs caller identity and shared state | Most user-facing flows |
| LSN token (causal consistency) | Exact; no fixed window | Token plumbing through clients; one extra query per read | APIs with their own clients, strict requirements |
| Return the created resource in the write response | Removes the most common read-after-write | Does not cover reads from other screens or services | Always, in addition |
| Synchronous replication | No stale replica reads when configured to wait for apply | Write latency and availability coupled to replicas | Rarely for this purpose |
| Managed read/write-splitting driver or proxy | Less custom code, topology awareness | Same consistency questions remain; another component | When the platform provides it |

### How the fix itself can fail

- The lazy proxy is not the `DataSource` the transaction manager and JPA use (someone injects the raw pool): routing silently reverts to the primary. Guardrail: a test asserting `pg_is_in_recovery()` in a `@ReplicaRead` method, and the routing counters on a dashboard.
- A write attempted on a replica connection: a read-write method joined a read-only transaction. PostgreSQL rejects it ("cannot execute INSERT in a read-only transaction"), but with Hibernate's flush mode `MANUAL` in a read-only transaction the change may simply never be flushed, which is silent data loss. Guardrail: `validateExistingTransaction`, and tests.
- All replicas marked unhealthy sends the whole read load to the primary, which may not survive it. Guardrail: cap the primary's read pool and shed or serve stale for `@ReplicaRead` use cases that prefer old data to no data.
- The pin window is shorter than actual lag during a burst. Guardrail: tie the window to measured lag (pin while lag > threshold) or use the LSN token for critical flows.
- Flapping health checks. Guardrail: hysteresis as above, and removal on consecutive failures only.
- Long reports on a replica are cancelled by replay conflicts, or delay replay if conflicts are deferred, which increases lag for everyone else. Guardrail: a dedicated reporting replica.
- Caches hide the fix: a 404 or stale object cached from a replica outlives the lag. Do not negative-cache recently created IDs; populate caches from primary reads.

### Follow-ups

**1.** Because of ordering inside transaction begin. The transaction manager obtains the connection in `doBegin`, and only afterwards publishes the transaction's name, isolation level and read-only flag to `TransactionSynchronizationManager`. A router consulted during `getConnection()` therefore sees no read-only flag and falls back to its default. The same is true of any key derived from transaction state. `LazyConnectionDataSourceProxy` fixes the ordering by returning a handle immediately and fetching the real connection on first use, after synchronisation is set up. Keys that are set before the transaction starts (a thread-local set by an outer aspect, for example for tenant routing) do not have this problem, provided the aspect runs before the transaction advice.

**2.** With default propagation it participates in the existing transaction: same connection, the primary, and the inner `readOnly = true` has no effect. That is desirable, since the read sees the outer transaction's uncommitted writes. If the inner method were `REQUIRES_NEW` and read-only it would get a separate connection, possibly to a replica, and could see neither the outer transaction's changes nor, because of lag, recently committed ones: a real source of bugs. The reverse nesting is the dangerous one: a writing method called inside a read-only transaction joins it and runs on a read-only (possibly replica) connection; depending on the layer that notices, the write fails or is never flushed.

**3.** In layers. Avoid the read: return the created or updated representation from the write. Pin: after a caller writes, send that caller's reads to the primary for a short window, tracked by session, cookie or a shared store keyed by user. Be exact where it matters: carry the commit's log position as a token and require the replica to have replayed past it, else use the primary. Classify use cases: only those explicitly marked as tolerating staleness go to replicas at all. And handle the cross-service version, where service B reads what service A just wrote: pass the token with the event or request, or have B read the primary for lookups triggered by fresh events. Retrying the 404 on the client is a workaround that hides the contract problem.

**4.** In Spring, the flag is a hint carried in the transaction definition: the manager publishes it to the thread, calls `Connection.setReadOnly(true)` on the connection, and for Hibernate sets the session's flush mode to `MANUAL` (no automatic flush, so no dirty checking at commit) and marks loaded entities read-only by default, which saves the snapshot copies (S09). It does not by itself prevent writes: explicit flushes and bulk or native statements still execute. In the driver, `setReadOnly(true)` is driver-specific: the PostgreSQL driver starts the transaction as `READ ONLY` so the server rejects writes; MySQL Connector/J sends a read-only transaction setting to the server by default; other drivers treat it as a hint or ignore it. On a physical replica the server rejects writes regardless. So "read-only" is an optimisation and a routing input, not a security or consistency guarantee.

**5.** Measure lag per replica continuously, with a method that is right when the primary is idle (heartbeat row or LSN comparison), and expose it. The router or the load balancer in front of the replicas removes a replica when lag exceeds a threshold or the probe fails, and readmits it only after several consecutive good probes. Define the fallback: reads go to remaining replicas, then to the primary up to a cap, then are shed or served stale according to the use case. Alert on lag itself, since a lagging replica usually signals a cause that needs fixing (long queries on the replica, write bursts, undersized replica; D16). With managed services, use their reader endpoints or drivers for membership but keep your own lag threshold, because their health checks usually test reachability, not freshness.

### What a weak answer misses

- The exact ordering: connection chosen in `doBegin`, flag published afterwards; hence the lazy proxy.
- That a read-only method inside a read-write transaction stays on the primary, and that this is correct.
- That `readOnly` means "does not write", not "may be stale"; routing needs its own explicit signal.
- That 100 ms of lag is longer than a client round trip, so read-after-write fails routinely, not rarely.
- The silent-write-loss case when a writer joins a read-only transaction, and the overload case when all replicas are ejected.

Related: D15 (read-your-writes across replicas), D16 (causes of replica lag), D20 (failover and connection handling), S08 (open-session-in-view), S09 (what read-only changes in Hibernate), S16 (pool budgets per target), S18 (propagation and proxies).
