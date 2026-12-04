# 34 — Solution: Home Timeline Fan-out (Twitter)

Staff-level reference guide for `34-problem-timeline-fanout.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Hybrid fan-out. A Strategy picks one of three policies per tweet from the author's active-follower count: push to all active followers (ordinary authors), push in rate-limited chunks on a separate lane (mid-size accounts), or do not push at all and merge at read time (accounts above about a million followers). Every fan-out unit is a bounded, self-contained, idempotent task of at most 1,000 followers, executed as one pipelined batch of guarded sorted-set inserts. A timeline key exists only for users who read recently: writes never create keys, reads refresh the expiry, and a missing key triggers a rate-limited rebuild. Deletes, blocks and mutes are enforced when tweets are hydrated at read time, never by a second fan-out.

Cross-references: outbox for publishing `tweet.created` (topic 01), rebalance mechanics when a handler is slow (01), `parallelStream` and the common pool (04), basic cache stampede and bulkheads (06), autoscaling consumers on lag (07), social-graph storage and cache leases (16), counters on tweets (21).

---

## 1. High-level design

```
                    WRITE PATH                                      READ PATH

 Tweet Service --outbox/CDC--> Kafka: tweet.created            Client: GET /v1/timeline/home
                                     |                                   |
                                     v                                   v
                          +---------------------+              +----------------------+
                          |  Fan-out Planner    |              |  Timeline Read API   |
                          |  FanoutPolicy       |              |  (stateless)         |
                          |  (Strategy)         |              +--+------+-------+----+
                          +--+--------+------+--+                 |      |       |
        pages follower ids   |        |      |  PULL: no tasks    |      |       |
        from Graph Service   |        |      +----------------+   |      |       |
                             v        v                       |   |      |       |
              Kafka: fanout.fast   Kafka: fanout.bulk         |   |      |       |
              (<= 10K followers)   (10K - 1M followers)       |   |      |       |
                     |                    |                   |   |      |       |
                     v                    v                   |   |      |       |
              +-------------+     +---------------+           |   |      |       |
              | Fast-lane   |     | Bulk-lane     |           |   |      |       |
              | workers     |     | workers       |           |   |      |       |
              | (no limit)  |     | (rate-limited)|           |   |      |       |
              +------+------+     +-------+-------+           |   |      |       |
                     |  guarded ZADD + trim, pipelined        |   |      |       |
                     v                    v                   |   v      |       |
              +--------------------------------------+        | +-----------+    |
              | Timeline cache: Redis Cluster        |<-------+-| 1. ZRANGE |    |
              | tl:{userId}  sorted set, <= 800      |  read    | tl:{user} |    |
              | key exists only for recent readers   |          +-----------+    |
              +--------------------------------------+                |          |
                                                                      v          |
              +--------------------------------------+        +---------------+  |
              | Author timeline cache                |<-------| 2. merge with |  |
              | ut:{authorId} recent tweet ids       |        | pull authors  |  |
              | (written by Tweet Service consumers) |        +---------------+  |
              +--------------------------------------+                |          v
                                                              +------------------------+
              +--------------------------------------+        | 3. hydrate + filter    |
              | Tweet cache / Tweet store            |<-------| deleted, blocked, muted|
              +--------------------------------------+        +------------------------+
```

### Write flow

1. Tweet Service commits the tweet and publishes `tweet.created` (outbox, topic 01). It also writes the tweet id into the author's own home timeline synchronously, so the author sees it at once.
2. A consumer maintains `ut:{authorId}`, the author's recent tweet ids (used by pull and by rebuild).
3. The **planner** reads `tweet.created`, asks the policy for a plan, and for push policies pages through the author's follower ids, emitting **tasks** of up to 1,000 follower ids to `fanout.fast` or `fanout.bulk`.
4. **Workers** execute each task as one pipelined batch of a Lua script per follower: insert the tweet id into `tl:{follower}` only if the key exists, then trim to 800.
5. For pull-policy authors nothing more happens. Their tweets are found at read time.

### Read flow

1. `ZRANGE tl:{user}` (newest first, with a cursor). On success, refresh the key's expiry.
2. If the key is missing: request a rebuild (single-flight, rate-limited) and serve a **quick timeline** assembled by pull from a subset of followed accounts.
3. Fetch recent ids from `ut:{author}` for each pull-policy author the user follows; merge by time, dedup by tweet id.
4. Hydrate tweet ids from the tweet cache (falling back to the tweet store), dropping deleted tweets and authors the user blocks or mutes.
5. Return the page and a cursor.

---

## 2. Low-level design

### API contracts

```
GET /v1/timeline/home?count=50&cursor=<opaque>
200: { "entries": [ { "tweetId": "1790000000000000001", "authorId": "991", ... } ],
       "nextCursor": "<opaque: createdAtMs:tweetId>",
       "degraded": false }            # true when served from a quick or partial timeline
```

The cursor is a position (`createdAtMs`, `tweetId`), not an offset: new tweets arriving at the head do not shift pages.

Kafka records:

```
tweet.created   key = tweetId   { tweetId, authorId, createdAtMs }
fanout.fast     key = null      { tweetId, authorId, createdAtMs, followerIds: long[<=1000], taskSeq, taskCount }
fanout.bulk     key = null      (same)
```

### Redis keys

| Key | Type | Content | Expiry |
|---|---|---|---|
| `tl:{userId}` | sorted set | member = tweet id (decimal string), score = created-at milliseconds; plus a sentinel member `~` with score `+inf` | 30 days, refreshed **on read only** |
| `ut:{authorId}` | sorted set | the author's most recent 200 tweet ids | none; trimmed by count |
| `tlb:{userId}` | string | rebuild-in-progress marker, `SET NX PX 30000` | 30 s |

### Durable stores (owned by other teams, shown for the access paths used)

```sql
-- Social graph (topic 16): followers of an author, paged by keyset
CREATE TABLE follower_edge (
    followee_id  BIGINT NOT NULL,
    follower_id  BIGINT NOT NULL,
    created_at   TIMESTAMP NOT NULL,
    PRIMARY KEY (followee_id, follower_id)            -- clustered: one range scan per author
);
-- SELECT follower_id FROM follower_edge
--  WHERE followee_id = ? AND follower_id > ? ORDER BY follower_id LIMIT 1000;

-- Tweet store: source of truth for rebuild and hydration
CREATE TABLE tweet (
    tweet_id    BIGINT PRIMARY KEY,                    -- Snowflake: time-ordered
    author_id   BIGINT NOT NULL,
    created_at  TIMESTAMP(3) NOT NULL,
    deleted_at  TIMESTAMP(3) NULL,
    body        VARBINARY(1200) NOT NULL
);
CREATE INDEX ix_tweet_author_recent ON tweet (author_id, tweet_id DESC);   -- "recent tweets by author"
```

Author metadata used by the policy (`active_follower_count`, `fanout_mode`, `mode_changed_at`) lives with the graph service and is cached in the planner.

### Key classes: Strategy for fan-out policy

```java
public enum Lane { FAST, BULK }

/** What to do with one tweet. */
public sealed interface FanoutPlan {
    record Push(Lane lane, boolean activeFollowersOnly) implements FanoutPlan {}
    record PullOnly() implements FanoutPlan {}
}

/** Strategy: each implementation is one way of delivering a tweet. */
public interface FanoutPolicy {
    boolean appliesTo(AuthorProfile author);
    FanoutPlan plan(AuthorProfile author, TweetCreated tweet);
}

@Component @Order(1)
final class PullOnlyPolicy implements FanoutPolicy {
    public boolean appliesTo(AuthorProfile a) { return a.fanoutMode() == FanoutMode.PULL; }
    public FanoutPlan plan(AuthorProfile a, TweetCreated t) { return new FanoutPlan.PullOnly(); }
}

@Component @Order(2)
final class ChunkedBulkPolicy implements FanoutPolicy {
    private final FanoutProperties props;
    ChunkedBulkPolicy(FanoutProperties props) { this.props = props; }
    public boolean appliesTo(AuthorProfile a) { return a.activeFollowers() > props.fastLaneMaxFollowers(); }
    public FanoutPlan plan(AuthorProfile a, TweetCreated t) { return new FanoutPlan.Push(Lane.BULK, true); }
}

@Component @Order(3)
final class PushAllPolicy implements FanoutPolicy {
    public boolean appliesTo(AuthorProfile a) { return true; }                 // default
    public FanoutPlan plan(AuthorProfile a, TweetCreated t) { return new FanoutPlan.Push(Lane.FAST, true); }
}

@Component
public class FanoutPolicySelector {
    private final List<FanoutPolicy> ordered;                                   // Spring injects in @Order
    public FanoutPolicySelector(List<FanoutPolicy> ordered) { this.ordered = ordered; }
    public FanoutPlan planFor(AuthorProfile author, TweetCreated tweet) {
        return ordered.stream().filter(p -> p.appliesTo(author)).findFirst().orElseThrow().plan(author, tweet);
    }
}
```

`fanoutMode` is a stored attribute of the author, changed by a slow background job with hysteresis (J5), not recomputed from the raw follower count on every tweet.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Delivery model | Hybrid push/pull selected per author | Push makes reads cheap; pull caps the cost of very large accounts | **Pure pull**: about 60 million lookups/s at read peak (A1). **Pure push**: a single tweet can consume the fleet for minutes (K4) |
| Timeline cache | Redis Cluster, sorted set per user | Server-side insert, dedup and trim in one atomic step; order-insensitive inserts | **Memcached**: the timeline is an opaque blob, so every insert is read-modify-write with compare-and-set retries. **Cassandra wide rows**: durable and large, but trimming creates tombstones and reads are slower; reasonable for a deeper archive tier, not for the hot 800. **Redis list**: more compact, but cannot dedup or insert out of order (K1) |
| Fan-out transport | Kafka, separate topics per lane | Durable buffer between tweet rate and Redis capacity; replay; independent consumer groups | **One topic with a priority field**: Kafka consumes in offset order, so a big job blocks small ones. **Direct RPC from the tweet path**: couples tweet latency to follower count |
| Unit of work | Task record carrying up to 1,000 follower ids | Bounded, self-contained, retryable; any worker can run any task | **One record per tweet**: unbounded work per record (J1, K4). **One record per delivery**: about 1.2 million records/s for no benefit |
| Redis client | Lettuce (async, pipelined) with a bounded request queue | Many commands per round trip without a thread per command | Synchronous one-command-per-call access: 1,000 round trips per task instead of a handful |
| Author recent tweets | `ut:{author}` in Redis plus a small in-JVM cache for pull-mode authors | Cheap pull and rebuild | Querying the tweet store per read: too slow at 200,000 reads/s |
| Enforcement of delete/block/mute | At hydration | One place, always current | A "remove" fan-out: races with the insert fan-out and costs as much again (K7) |

---

## 4. Production code and configuration

### 4.1 The guarded insert (Lua)

```lua
-- KEYS[1] = tl:{userId}   ARGV[1] = createdAtMs   ARGV[2] = tweetId   ARGV[3] = max entries incl. sentinel
if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0                                   -- no timeline: user is inactive or evicted; do NOT create one
end
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])                      -- idempotent: same member, same score
redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -(tonumber(ARGV[3]) + 1)) -- keep the highest ARGV[3] scores
return 1
```

`ZADD` does not alter the key's expiry, so fan-out never extends a timeline's life. One key per invocation, so it is valid in cluster mode.

### 4.2 Planner: one tweet becomes bounded tasks

```java
@Component
class FanoutPlanner {
    private static final int TASK_SIZE = 1_000;
    private final AuthorProfiles authors;                // cached author metadata
    private final FanoutPolicySelector policies;
    private final GraphClient graph;                     // keyset-paged follower ids
    private final KafkaTemplate<String, FanoutTask> kafka;
    private final FanoutProperties props;

    @KafkaListener(topics = "tweet.created", groupId = "fanout-planner")
    public void onTweet(TweetCreated tweet) {
        AuthorProfile author = authors.get(tweet.authorId());
        switch (policies.planFor(author, tweet)) {
            case FanoutPlan.PullOnly p -> { /* nothing to do: found at read time */ }
            case FanoutPlan.Push push -> emitTasks(tweet, author, push);
        }
    }

    private void emitTasks(TweetCreated tweet, AuthorProfile author, FanoutPlan.Push push) {
        String topic = push.lane() == Lane.FAST ? props.fastTopic() : props.bulkTopic();
        long cursor = 0;
        int seq = 0;
        while (true) {
            long[] page = graph.followerIdsAfter(author.id(), cursor, TASK_SIZE, push.activeFollowersOnly());
            if (page.length == 0) break;
            kafka.send(topic, new FanoutTask(tweet.tweetId(), author.id(), tweet.createdAtMs(), page, seq++));
            cursor = page[page.length - 1];
            if (page.length < TASK_SIZE) break;
        }
        kafka.flush();          // surface send failures before the tweet.created offset is committed
    }
}
```

Bounds: a bulk-lane author has at most 1 million active followers, so at most 1,000 pages and 1,000 small records per tweet, held one page at a time (`long[1000]` is 8 KB). If the planner crashes mid-way the record is redelivered and tasks are emitted again; workers are idempotent, so duplicates are harmless. For authors near the top of the bulk range the planner hands the paging itself to a dedicated planner group (same code, separate topic) so one large author cannot delay planning of ordinary tweets.

### 4.3 Worker: pipelined, bounded, idempotent

```java
@Component
class FanoutWorker {
    private final StatefulRedisClusterConnection<String, String> connection;
    private final String scriptSha;                        // loaded at startup with SCRIPT LOAD
    private final Semaphore inFlight;                      // bounds commands queued in the client
    private final RateLimiter bulkLimiter;                 // Resilience4j; protects shared Redis capacity
    private static final String CAP = "801";               // 800 entries + sentinel

    @KafkaListener(topics = "${fanout.fast-topic}", groupId = "fanout-fast", concurrency = "8")
    public void fast(FanoutTask task) throws InterruptedException { deliver(task); }

    @KafkaListener(topics = "${fanout.bulk-topic}", groupId = "fanout-bulk", concurrency = "8")
    public void bulk(FanoutTask task) throws InterruptedException {
        RateLimiter.waitForPermission(bulkLimiter, task.followerIds().length);   // deliveries/s budget
        deliver(task);
    }

    private void deliver(FanoutTask task) throws InterruptedException {
        long[] followers = task.followerIds();
        if (!inFlight.tryAcquire(followers.length, 2, TimeUnit.SECONDS))
            throw new FanoutBackpressureException();       // listener error handler backs off and retries

        try {
            RedisAdvancedClusterAsyncCommands<String, String> redis = connection.async();
            String score = Long.toString(task.createdAtMs());
            String member = Long.toString(task.tweetId());
            List<RedisFuture<Long>> futures = new ArrayList<>(followers.length);
            for (long follower : followers) {
                futures.add(redis.evalsha(scriptSha, ScriptOutputType.INTEGER,
                        new String[] { "tl:" + follower }, score, member, CAP));
            }
            // Lettuce writes commands without waiting for replies and routes each to its slot's node.
            boolean done = LettuceFutures.awaitAll(Duration.ofMillis(1500), futures.toArray(new RedisFuture[0]));
            if (!done) {
                futures.forEach(f -> f.cancel(false));
                throw new FanoutTimeoutException(task);     // whole task retried; ZADD is idempotent
            }
        } finally {
            inFlight.release(followers.length);
        }
    }
}
```

Notes:
- A task is at most 1,000 commands and normally completes in 10–20 ms, so running it on the listener thread keeps the poll loop comfortably inside `max.poll.interval.ms` (topic 01, K6). Chunking is what makes that safe.
- After a Redis restart or failover the script cache may be empty and `EVALSHA` returns `NOSCRIPT`. Catch it, `SCRIPT LOAD` again on all nodes, retry the task.
- `awaitAll` returning `true` means all futures completed, including exceptionally; a real implementation inspects them and retries on errors such as `MOVED` storms or `OOM`.

### 4.4 Read path with a deadline and degradation

```java
@Service
public class HomeTimelineService {
    private final TimelineCache timelines;           // Redis tl:{user}
    private final AuthorTimelines authorTimelines;   // ut:{author} with in-JVM cache for pull authors
    private final GraphClient graph;
    private final TweetHydrator hydrator;            // tweet cache -> store; applies delete/block/mute
    private final RebuildCoordinator rebuilds;
    private final Executor readPool;                 // bounded, dedicated; never the common pool

    public TimelinePage home(long userId, Cursor cursor, int count) {
        boolean degraded = false;

        List<Entry> pushed = timelines.page(userId, cursor, count * 2);      // null => key missing
        if (pushed == null) {
            rebuilds.request(userId);                                         // single-flight, rate-limited
            pushed = List.of();
            degraded = true;
        }

        List<Long> pullAuthors = degraded
                ? graph.topFollowees(userId, 50)                              // quick timeline
                : graph.pullModeFollowees(userId);                            // usually a handful

        List<Entry> pulled = CompletableFuture
                .supplyAsync(() -> authorTimelines.recent(pullAuthors, cursor, count), readPool)
                .completeOnTimeout(null, 80, TimeUnit.MILLISECONDS)
                .exceptionally(ex -> null)
                .join();
        if (pulled == null) { pulled = List.of(); degraded = true; }

        List<Entry> merged = Stream.concat(pushed.stream(), pulled.stream())
                .collect(Collectors.toMap(Entry::tweetId, Function.identity(), (a, b) -> a))  // dedup
                .values().stream()
                .sorted(Entry.NEWEST_FIRST)
                .limit(count + 10L)                                           // spare for filtered-out tweets
                .toList();

        List<Tweet> tweets = hydrator.hydrateVisible(userId, merged, count);  // drops deleted/blocked/muted
        return TimelinePage.of(tweets, degraded);
    }
}
```

### 4.5 Configuration

```yaml
spring:
  data:
    redis:
      timeout: 500ms                        # command timeout; the Lettuce default is far too long (J3)
      cluster:
        nodes: ${REDIS_CLUSTER_NODES}
        max-redirects: 3
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 50                  # 50 tasks x ~15 ms = under 1 s per poll
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 60000
    producer:
      acks: all
      properties:
        enable.idempotence: true
        linger.ms: 5
        compression.type: lz4

fanout:                                     # application properties, not framework keys
  fast-topic: fanout.fast
  bulk-topic: fanout.bulk
  fast-lane-max-followers: 10000
  pull-threshold-enter: 1000000             # hysteresis, see J5
  pull-threshold-exit: 700000
  bulk-deliveries-per-second: 400000        # shared across pods via per-pod share
  max-in-flight-commands: 20000
```

Lettuce client options set in code: `ClientOptions.requestQueueSize(...)` to a bounded value and `disconnectedBehavior(REJECT_COMMANDS)`, plus periodic and adaptive cluster topology refresh.

Redis server:

```
maxmemory 48gb                      # on a 64 GB node: headroom for fork/replication buffers
maxmemory-policy volatile-ttl       # evict the keys closest to expiry = least recently READ (K2)
zset-max-listpack-entries 128       # default; raising it trades CPU for memory (K1)
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Push, pull, or hybrid

**Pure pull.** Every read fetches recent tweets for each followed account: 200,000 reads/s x 300 followees = **60 million lookups/s** at peak, plus a 300-way merge per request inside a 200 ms budget. Reads outnumber tweets by roughly 9 to 1 (3.75 billion against 400 million per day), so pull does the expensive work on the frequent operation.

**Pure push, ordinary authors only.** 400 million tweets x 100 active followers = 40 billion inserts/day = 463,000/s average, about **1.2 million/s** at peak. A read is one range query. That is 50 times less work than pull at peak.

**Pure push, including the large accounts.** 500,000 tweets/day x 5 million followers = 2.5 trillion inserts/day = **29 million/s average** — about 60 times the load of all other authors combined, from 0.1% of tweets. And it arrives in bursts: one tweet from the largest account is 100 million inserts.

Conclusion: push is right for nearly everyone, and catastrophically wrong for about 10,000 accounts. Pull for only those accounts adds a handful of lookups per read (most users follow few of them). Hence hybrid.

#### A2. Where is the threshold?

Cost model per author, per day:

- Push cost = tweets/day x active followers (inserts).
- Pull cost = (reads/day by their followers) = active followers x reads per follower per day (one extra lookup per read, per pull author followed).

With 15 reads per user per day, push is cheaper in total whenever the author tweets fewer than about 15 times a day — which would suggest pushing even very large accounts. So total cost is **not** what sets the threshold. Two other things do:

1. **Burst size and delivery latency.** A push is a spike proportional to follower count at an unpredictable moment; a pull is spread evenly across reads. The threshold is the largest burst the bulk lane can absorb inside its SLO: at a 400,000 deliveries/s bulk budget and a 60-second target, a single tweet may be at most about 24 million deliveries if it had the lane to itself, and far less when several large accounts tweet together. One million is a conservative choice that leaves room for 20–40 concurrent large fan-outs.
2. **Read-side fan-in.** Each pull author a user follows costs a lookup per read. If the threshold were 10,000 followers, a typical user would follow dozens of pull authors and the read path would drift back toward pure pull. At one million, most users follow fewer than ten.

So: use **active** follower count (it is what determines work), set the pull threshold from bulk-lane capacity and SLO, and check that the resulting distribution of "pull authors followed per user" keeps p99 read cost acceptable. Review it as capacity changes; it is a tuning parameter with a derivation, not a constant.

#### A3. Fan out to whom?

Registered followers average 250 per tweet; active ones 100. Pushing only to active users cuts inserts from 100 billion to 40 billion a day — a 60% saving in writes and, more importantly, in memory: 300 million cached timelines instead of well over a billion.

"Active" is not a flag someone has to maintain. It is **the existence of the user's timeline key**: created or refreshed when the user reads, expiring 30 days after the last read, never created by a write (section 4.1). The planner can additionally skip known-inactive followers using the graph service's active-follower index, which saves the Redis round trip too; the guarded script is the authoritative check.

What is owed on return: a rebuild from source data (K3), and correct behaviour while it runs.

#### A4. Single points of failure

| Component down or slow | User sees | Degraded mode |
|---|---|---|
| Fan-out pipeline (planner, workers, Kafka) | Timelines stop updating with ordinary authors' tweets; own tweets and pull-mode authors still appear | Reads continue from cache. If lag exceeds a threshold, the read path widens the pull set (top followees by affinity) so fresh tweets from close connections still appear. Backlog drains on recovery; tasks are idempotent |
| Timeline cache shard | Affected users' keys missing or erroring | Treat as "missing": quick timeline by pull, `degraded: true`, rebuild when the shard is back (K8). Never an error page |
| Social graph service | Planner cannot page followers; read path cannot list pull authors | Planner pauses and lag grows (acceptable for minutes). Read path uses a cached pull-author list per user, or skips the merge |
| Tweet store / tweet cache | Hydration fails | Serve what the tweet cache has; drop entries that cannot be hydrated rather than failing the page. Never show an unhydrated id as if it were visible — the visibility check lives here |
| Author timeline cache | Pull authors' tweets missing | Pushed entries only, flagged degraded |

The pattern: the pushed cache and the pull path are substitutes for each other, so each is the other's fallback.

#### A5. Consistency

| Guarantee | Level | Mechanism |
|---|---|---|
| Author sees own tweet immediately | Strict | Synchronous insert into the author's own timeline on the tweet path, plus the client inserting it locally |
| Followers see the tweet | Eventual, bounded: 5 s (fast lane), 60 s (bulk lane) | Asynchronous fan-out with lag SLOs |
| Deleted tweet never shown | Strict at read | Enforced at hydration against the tweet store/cache, which carries tombstones |
| Block or mute applied a second ago | Strict at read | The viewer's block/mute set is read (from a small per-user cache with short expiry, or invalidated on change) during hydration |
| Ordering | Newest first by creation time; arrival order is irrelevant | Sorted set ordered by score |
| Completeness | Best effort | The cache may miss entries after failover (K8); acceptable because nobody can tell that one of 800 tweets is absent |

The principle: correctness requirements that have legal or safety weight (deletes, blocks) are enforced on the read path against the source of truth. The cache holds candidates, not decisions.

#### A6. Sharding the timeline cache

- Partition by user id: Redis Cluster hashes the key into 16,384 slots spread over the primaries. Timelines are uniform in size (capped at 800), so there are no big keys and no skew by construction.
- A 1,000-follower task touches up to 1,000 different slots. The client routes each command to the node owning its slot and pipelines per node connection. With 150 primaries, a task spreads over most of them: about 7 commands per node. Multi-key commands and multi-key scripts are impossible across slots, which is why the script takes exactly one key.
- Sizing: memory, not CPU, dictates node count. At roughly 24 KB per timeline in compact form (K1), 300 million timelines are 7.2 TB; at 48 GB usable per node that is 150 primaries. Write CPU needs far fewer: 1.2 million script calls/s over 150 primaries is 8,000/s per node, against a single-threaded capacity in the tens of thousands.
- Replication: one replica per primary (a second copy doubles the bill to 14.4 TB). It is a cache, but a cache whose loss triggers a rebuild storm against the graph and author-timeline tiers (K8). The replica is bought to avoid the storm, not to protect data. Three copies are hard to justify; zero is reckless.

#### A7. [Staff] Ranked timelines and multiple regions

**(a) Ranking.** The cache stops being "the timeline" and becomes the **candidate set**. Changes:
- Read path: fetch candidates (a few hundred recent ids), fetch features, score, return the top N. Latency budget now includes a model call, so candidate fetch must be cheaper and the ranker needs its own deadline and a fallback to chronological order.
- The 800 cap is now a recall decision: a low-volume close friend's tweet from two days ago must still be in the set. Either deepen the cache or add pull-based candidate sources (the user's top-affinity authors) — which the hybrid read path already knows how to merge.
- Pagination can no longer be a time cursor over the cache; the service must remember what was served (a per-session served set) to avoid repeats.
- Fan-out latency matters less for ranked surfaces and more for "latest" views; lanes may be re-tuned.
- The fan-out system itself barely changes, which is the argument for keeping it a dumb, order-insensitive candidate store.

**(b) Regions.** Timeline caches are per region and are never replicated across regions: replicate the **events** (`tweet.created`) and let each region fan out into its own cache for the users homed there. The planner in each region pushes only to local users, so total fan-out work is unchanged.

On a region failure, its users are routed to the surviving regions, where they have no timeline keys. That is the returning-user rebuild (K3) at the scale of a third of the user base. Preparation:
- Capacity: each region holds memory headroom for its share of a failed region's active users (with three regions, about 50% above its own load), or accepts a shallower cache (say 200 entries) for displaced users.
- Rebuild admission control and the quick-timeline fallback are the mechanism that keeps the surviving regions alive in the first minutes; rebuild rate is set from what the author-timeline and graph tiers can absorb, not from demand.
- Optionally, keep a thin warm standby: fan out a sampled or shallow timeline for the other regions' most active users.
- Game-day it. A plan for losing a region that has never been exercised is a hope.

### Java, Spring Boot, and concurrency

#### J1. The naive fan-out worker

**Causal chain.**
- `allFollowers` returns 2 million ids as `List<Long>`: 2 million `Long` objects at 16 bytes plus 4-byte references is about 40 MB live, plus a JSON or protobuf response buffer of similar size, plus `ArrayList` growth copies. Several such tweets in one polled batch, across listener threads, and a 4 GB heap is in back-to-back collections, then `OutOfMemoryError` or a container OOM kill.
- `parallelStream` runs on the common fork-join pool: 7 workers plus the calling thread on an 8-core pod. Each `add` is a synchronous round trip of 0.5 ms. 2,000,000 x 0.5 ms / 8 = **125 seconds** for one record.
- The listener thread is inside that record for 125 s; with a few more large tweets in the same batch it exceeds `max.poll.interval.ms` (5 minutes by default). The consumer is evicted, the group rebalances, the offset was never committed, and another consumer starts the same 2-million-follower record from the beginning. That is the storm of topic 01, K6.
- Meanwhile every other listener thread on the pod that uses a parallel stream shares the same 7 common-pool workers, so ordinary tweets queue behind the big one (topic 04).

**The defects:**
1. Unbounded work per record: one message can mean one insert or 100 million.
2. The full follower list is materialised in memory, boxed.
3. One network round trip per insert instead of pipelining.
4. The common pool is used for blocking I/O, with no isolation and no bound that relates to Redis capacity.
5. No bound on what happens when Redis is slow: no timeout, no backpressure.
6. The write creates the key if absent: every registered follower, active or not, gets a timeline (memory explosion), and evicted users get one-entry timelines (K2).
7. No trim: timelines grow without limit.
8. No policy: celebrities are pushed like everyone else.
9. The score.

**The score.** Sorted-set scores are IEEE-754 doubles, exact only for integers up to 2^53 (about 9.0 x 10^15). Snowflake tweet ids are 64-bit and currently around 10^18. Stored as scores they are rounded: neighbouring ids collapse to the same score, ordering between them falls back to comparing members as strings, and range queries by score with a cursor skip or repeat entries. Use the creation time in milliseconds (about 1.7 x 10^12, exact) as the score and the id as the member; or give every member score 0 and rely on lexicographic ordering of fixed-width members.

#### J2. Sizing the worker pool

**Formula.** Required concurrency = arrival rate x service time. 1.2 million deliveries/s is 1,200 tasks/s; each takes 0.015 s; so **18 tasks in flight** on average. Provision about three times that for variance: around 50–60, for example 8 pods x 8 listener threads. Thread count is tiny because a thread spends its time waiting on one pipelined batch, not on 1,000 round trips.

**Redis ten times slower.** Service time becomes 150 ms and the same throughput needs 180 in flight. The fleet has 64, so throughput falls to about 64 / 0.15 = 427 tasks/s and lag grows. Adding threads raises the number of commands outstanding against a datastore that is already saturated or failing over; it lengthens Redis's queue, worsens latency for the read path sharing those nodes, and achieves no extra throughput because the bottleneck is Redis's single command thread per shard. The correct reactions: let Kafka hold the backlog (that is its job), keep concurrency fixed or reduce it, shed the bulk lane first, and alert on lag in seconds.

**`Executors.newFixedThreadPool(64)`.** It is backed by an unbounded `LinkedBlockingQueue`. If the listener hands tasks to it and returns, the poll loop runs at Kafka speed while the pool drains at Redis speed; the difference accumulates on the heap as queued tasks (each holding a `long[1000]`), and offsets are committed for work not done — lost on a crash. Use either no executor (do the bounded task on the listener thread, as in 4.3, so Kafka's own flow control applies), or a `ThreadPoolExecutor` with a bounded `ArrayBlockingQueue` and a blocking or caller-runs rejection policy, committing offsets only for completed work.

**Virtual threads.** They remove the cost of a blocked thread, which was never the constraint here. They also remove the implicit concurrency limit a platform pool provides, so the semaphore and rate limiter become the only bounds and must exist (topic 06). No change to the sizing arithmetic, which is about Redis.

#### J3. The Redis client as an unbounded queue

**Where the memory was.** Lettuce is asynchronous: `evalsha(...)` returns a future immediately and the command is placed in the connection's queue to be written, then held in a second structure awaiting its reply. While a shard is unreachable, commands for its slots are accepted and buffered (by default the client queues commands while disconnected, expecting to reconnect). Workers keep consuming tasks — nothing blocks them — and each task adds 1,000 command objects with their key and argument buffers. Forty seconds at hundreds of tasks per second is millions of buffered commands: gigabytes. When Redis returns, the pods are in a GC death spiral or already killed, and their restart replays the same backlog.

**Bounds.**
- `ClientOptions.requestQueueSize`: caps queued commands per connection; beyond it, calls fail fast with an exception. The default is effectively unlimited.
- `ClientOptions.disconnectedBehavior(REJECT_COMMANDS)`: fail immediately when the connection is down instead of buffering.
- An application-level semaphore on in-flight commands (4.3), so the bound is expressed in terms the application understands and enforced before allocation.
- A command timeout so that futures do not sit forever.

**When the bound is hit:** fail the task, do not acknowledge the Kafka record, back off (the listener's error handler with a back-off, or pausing the container), and retry. The backlog then lives in Kafka, on disk, rather than on the heap.

**Timeout.** A fan-out batch should finish in tens of milliseconds; a command timeout of a few hundred milliseconds and a batch deadline of 1–2 seconds are appropriate. Lettuce's default command timeout is 60 seconds unless configured (`spring.data.redis.timeout` in Spring Boot 3), which in practice means "no timeout" for this workload.

#### J4. In-JVM caches on the read path

**Why count is the wrong bound.** Entries differ in size by two orders of magnitude: a plain tweet is a few hundred bytes; one with media descriptors, entities, a quoted tweet and a card can be tens of kilobytes. As the content mix shifts, the same entry count holds several times more bytes. A count bound says nothing about heap.

**Proper bounds.**
- Bound by weight: Caffeine `maximumWeight` with a `weigher` that estimates the entry's retained bytes, and a total budget of a fixed fraction of the heap (for example 10–15%).
- Short expiry (seconds), since the point is absorbing bursts of identical lookups, not being a second database.
- Be selective about what lives here. Good candidates: recent ids of pull-mode authors (about 10,000 authors x 200 ids — a few megabytes — and read by a large share of requests, J6), and the viewer-independent tweet objects for the hottest few hundred thousand tweets. Bad candidates: per-user timelines (300 million of them, low reuse per pod) and anything viewer-specific.
- Everything else stays in the shared tweet cache, off-heap from the JVM's point of view.

**Effect on the collector.** Millions of long-lived objects are promoted to the old generation. They enlarge the live set that concurrent marking must trace, churn through eviction creates old-generation garbage and fragmentation (mixed collections in G1), and reference-rich object graphs (a tweet with nested entities) cost more to trace than flat ones. Options, in order: make the cache smaller; store entries as compact serialized `byte[]` (one object per entry, deserialize on hit — CPU for memory); move to a collector designed for large live sets (generational ZGC); or move the cache off-heap or out of process. Diagnosing whether growth is a cache or a leak is topic 06.

#### J5. Strategy for fan-out policy

Interface and selector are in section 2. Points to make:
- Policies are stateless beans; the selector takes the first that applies, in a declared order, with push-all as the default.
- The decision input is a **stored author attribute** (`fanoutMode`), not a live comparison of follower count with a constant. That makes the transition a controlled event.
- New policies drop in without touching the planner: "push to currently connected followers only" for live events, or "pull during incident" as an operational override.
- The read path uses the same attribute to decide which followees to pull, so the two sides cannot disagree.

**Crossing the threshold.**

*Push to pull* (the account grew). Tweets already pushed remain in followers' timelines; new tweets are found by pull. During the overlap, a tweet can be present both ways. The merge dedups by tweet id (4.4), so this direction is safe. The only requirement is ordering of the switch: readers must start pulling the author **before** the planner stops pushing.

*Pull to push* (the account shrank, or the threshold was raised). Tweets posted while the author was in pull mode were never written to anyone's timeline. If readers stop pulling the moment the mode flips, those tweets vanish from every follower's timeline until they age out of relevance. Fix: keep the author in the readers' pull set for a **grace period** after the switch — at least as long as it takes for the gap to scroll out of the 800-entry window (days) — by storing `mode_changed_at` and treating "push, changed recently" as "push and pull".

*Flapping.* An account hovering at the threshold would switch repeatedly. Use hysteresis (enter pull at 1,000,000 active followers, exit at 700,000) and a minimum dwell time. Mode changes are made by a background job, logged, and rate-limited.

#### J6. Read-path merge under a deadline

**Concurrency with a deadline.** The pushed-timeline read and the pull-author lookups are independent; run them concurrently on a dedicated bounded executor (never the common pool, topic 04) and apply `completeOnTimeout` or `orTimeout` to each. Pull lookups for N authors are a single pipelined multi-key read grouped by node, not N sequential calls. An overall request deadline is passed down so later stages know how much time remains; structured concurrency (`StructuredTaskScope`, a preview API in Java 21) expresses this more directly where preview features are acceptable.

**Degradation ladder.**

| Slow or missing | Response |
|---|---|
| Pull-author lookup | Return pushed entries only, `degraded: true`. Missing a celebrity tweet for one refresh is invisible |
| Hydration of some ids | Drop those entries, return a shorter page. Never return an entry whose visibility could not be checked |
| Hydration entirely | Serve from the tweet cache only; if empty, return the client's last page with a retry hint rather than an error |
| Timeline key missing | Quick timeline by pull from the user's top 50 followees, `degraded: true`, rebuild requested |
| Timeline cache erroring | Same as missing |

Each fallback needs a bulkhead so that a slow dependency does not consume the request threads (topic 06).

**[Staff] The hot author key.** If 30% of users follow one account, `ut:{thatAuthor}` is read by 60,000 requests/s at peak — all landing on one Redis shard, which also serves 2 million other keys. That shard's latency rises for everyone on it. Remedies, cheapest first:
1. **In-JVM cache** of pull-mode authors' recent ids with a 1–5 second expiry. There are only about 10,000 such authors; each read pod holds all of them in a few megabytes. Redis load for these keys drops from tens of thousands per second to (pods / expiry) per second. Refresh in the background or with single-flight loading so expiry does not stampede.
2. Read from replicas for these keys (staleness of a second is fine).
3. Client-side key replication: write the key under several suffixes that hash to different slots and read a random one.

The first is sufficient and is why the list of pull authors is deliberately small.

### Database, transactions, and Kafka

#### K1. Redis data structure and memory

| Need | List | Sorted set |
|---|---|---|
| Insert newest | `LPUSH`, O(1) | `ZADD`, O(log N) |
| Trim to 800 | `LTRIM 0 799` | `ZREMRANGEBYRANK 0 -801` |
| Page read | `LRANGE` by index; O(offset) for deep pages; index shifts as tweets arrive | Range by score with a position cursor; stable |
| Dedup on retry | No: a retried task inserts twice | Yes: same member is a no-op |
| Out-of-order insert | No: head or tail only, so a delayed bulk-lane task puts an old tweet at the top | Yes: placed by score |
| Remove a specific entry | `LREM`, O(N) | `ZREM`, O(log N) |

Fan-out is at-least-once and unordered (K6), so dedup and out-of-order insert are requirements. **Sorted set.** A list would be acceptable only with a strictly ordered, exactly-once pipeline, which is far more expensive than the memory saved.

**Memory.** A sorted set has two encodings:
- **Listpack** (called ziplist before Redis 7): one contiguous byte array of member/score pairs. Roughly the member bytes plus a few bytes each — about 30 bytes per entry for a 19-digit id and a millisecond score.
- **Skiplist plus hash table**: every member is its own allocation, with a skiplist node, forward pointers, and a dictionary entry. Roughly 100 bytes or more per entry (treat as an order of magnitude; measure with `MEMORY USAGE`).

Redis uses listpack while the set has at most `zset-max-listpack-entries` members (default 128) and every member is at most `zset-max-listpack-value` bytes (default 64); beyond that it converts.

| Encoding at 800 entries | Per timeline | 300 million timelines | With one replica |
|---|---|---|---|
| Skiplist (default settings) | about 80 KB | 24 TB | 48 TB |
| Listpack (threshold raised to 800+) | about 24 KB | 7.2 TB | 14.4 TB |

The threshold is a real trade-off: listpack inserts are O(N) memory moves (shifting up to 24 KB) and lookups are linear scans. At 8,000 writes/s per node that is affordable, and the saving is 17 TB of RAM per copy; but verify under load, since it also lengthens each command on a single-threaded server. Further compaction for the Staff answer: store the id as 8 raw big-endian bytes with score 0 and order lexicographically, roughly halving again; or cap inactive-leaning users at fewer entries.

**Score and member.** Member = tweet id (the identity, so dedup works). Score = creation time in milliseconds, exactly representable in a double (J1). Ties within a millisecond are ordered by member, which is deterministic. The cursor carries both values.

#### K2. Eviction

**What LRU evicts in a push system.** For LRU purposes, a write is a use. Fan-out writes to a timeline every time anyone the user follows tweets — whether or not the user has opened the app in a year. So the least recently "used" keys are those of users who follow quiet accounts, not users who are inactive. A lapsed user following 2,000 busy accounts has the hottest key in the cluster. LRU (and LFU) measure the wrong thing. (Recent Redis versions have a per-client option to stop commands from updating access time — `CLIENT NO-TOUCH`, added around 7.2 — which fan-out connections could use; check your version. The design below does not depend on it.)

**Write after eviction, unguarded.** A plain `ZADD` creates the key. The user's timeline now exists with one entry. On their next read the service finds a key, concludes the cache is populated, and shows a timeline containing a single tweet — or a dozen, depending on how long ago the eviction was. Nothing signals that 799 entries are missing.

**Design.**
1. **Writes never create keys**: the Lua guard in 4.1 (`EXISTS` then `ZADD`). Sorted sets have no "add only if the key exists" flag — `XX` applies to members — so a script is needed.
2. **Only reads set expiry**: on every successful timeline read, `EXPIRE tl:{user} 2592000`. Writes that modify a sorted set leave the expiry untouched. The remaining time to live is therefore a direct measure of time since last read.
3. **Evict by expiry**: `maxmemory-policy volatile-ttl` removes the keys with the shortest remaining time to live first — the users who read longest ago. (Like the other policies it works on a sample of keys, so it is approximate.) Keys without an expiry (`ut:*`) are never evicted under a `volatile-*` policy, so they should live in a separate cluster or be sized explicitly.
4. **Capacity so eviction is rare**: size memory for the 30-day active set; eviction under pressure is a safety valve that shortens the effective window, not the normal mechanism. Alert on evicted-key rate.

Avoid `noeviction` here: at the memory limit, writes fail and fan-out stalls. Avoid `allkeys-*`: it can evict a timeline regardless of when it was read.

**Evicted versus empty.** Redis deletes a sorted set when its last member is removed, so a user whose rebuild produces nothing (follows nobody, or only silent accounts) has no key and would be rebuilt on every read. Keep a **sentinel member** in every timeline: member `~` with score `+inf`. The key then always exists once built; the sentinel sorts first in a newest-first read and is skipped; the trim keeps 801 entries so the sentinel (the highest score) is never trimmed. "Key missing" now means exactly one thing: not built, or expired, or evicted.

#### K3. Rebuild for returning users

**Procedure.**
1. Acquire the rebuild marker: `SET tlb:{user} <owner> NX PX 30000`. If it is held, someone else is rebuilding: serve the quick timeline.
2. **Create the key first**, containing only the sentinel, with its expiry. From this moment fan-out writes land.
3. Load the user's followees (average 300, at most 5,000), excluding pull-mode authors.
4. Pipelined read of the newest ~20 ids from each `ut:{author}` (grouped by node).
5. Merge, take the newest 800, `ZADD` them into the timeline (a union with whatever fan-out has added meanwhile), trim.
6. Delete the marker.

Cost: about 300 small reads (6,000 ids), one graph call, one multi-member write: tens of milliseconds, roughly 300 lookups against the author-timeline tier.

**The lost-tweet interleaving** (if the key is created at the end instead):

| Time | Rebuild | Fan-out of tweet T by author A |
|---|---|---|
| 1 | reads `ut:A` — T not yet there | |
| 2 | | T is created, added to `ut:A` |
| 3 | | worker runs the guarded insert for this user: key absent, skipped |
| 4 | writes the merged timeline, creating the key | |

T is in neither the rebuild's snapshot nor the timeline, and will never be delivered. Creating the key (with the sentinel) **before** reading closes the window: at time 3 the insert succeeds, and step 5's `ZADD` is a union, so nothing is overwritten. The operations commute; the order of fan-out and rebuild writes no longer matters. The same reasoning is why rebuild must add to the set rather than replace it.

**Five million returning users in ten minutes.** That is 8,300 rebuilds/s, each about 300 lookups: **2.5 million extra lookups/s** on the author-timeline tier and 8,300 extra graph calls/s, on top of normal load and coinciding with a traffic peak (the event is why they came back). Controls:
- **Admission control**: a rebuild queue drained at a fixed rate derived from the spare capacity of the tiers it reads (say 2,000/s), with priority for users who are actively requesting.
- **Serve something immediately**: the quick timeline — pull from the user's 50 most relevant followees, about 50 lookups, cacheable in the JVM for a minute — marked degraded. The user sees fresh content at once; the full timeline appears on a later refresh.
- **Single-flight per user**: the `SET NX` marker. App launch typically fires several timeline requests; without it each would rebuild.
- **Shallower first build**: build 200 entries now, deepen lazily when the user scrolls.
- Pre-warming before known events (re-engagement pushes are sent by your own company: stagger them, and rebuild ahead of sending).

Basic stampede techniques are in topic 06 and leases in topic 16; the specifics here are that the rebuild is expensive, per-user, and its demand is correlated across users.

#### K4. The celebrity tweet

**If pushed.** 100 million inserts against a fleet whose entire peak capacity is 1.2 million/s: **83 seconds of the whole fleet** for one tweet, during which every other tweet waits. Seven tweets in a thread: almost ten minutes. And that assumes the planner could even enumerate 100 million follower ids promptly (100,000 pages).

**As one Kafka record.** The consumer that receives it is inside one record for minutes to hours, exceeds `max.poll.interval.ms`, is evicted, and the record is redelivered to the next consumer, which meets the same fate: a poison message by size rather than by content. Every partition that consumer owned stalls with it (topic 01, K6). Chunking into tasks fixes the consumer-liveness problem but not the capacity problem; only not pushing fixes that.

**Under hybrid.** Zero fan-out writes. The cost moves to reads: every timeline request from a follower looks up this author's recent ids. That is better in three ways: the cost is spread uniformly over time instead of arriving as a spike; it is paid only by users who actually open the app; and it is trivially cacheable, because every reader wants the same small value (J6). The hot spot becomes a hot read key, which a few megabytes of in-JVM cache removes, instead of a write burst nothing can absorb.

#### K5. Fan-out lag and priority lanes

**Why not one topic.** A Kafka partition is consumed in offset order. If a 900-task fan-out for a large account sits ahead of a 1-task fan-out for an ordinary user in the same partition, the small one waits. Consumers cannot skip ahead without abandoning offset-based commits, and there is no broker-side priority.

**Lanes.** Separate topics, consumer groups and deployments per class of work:
- `fanout.fast`: authors with at most 10,000 active followers — the vast majority of tweets, 1–10 tasks each. SLO: 5 s.
- `fanout.bulk`: 10,000 to 1 million. SLO: 60 s.
- (Pull-mode authors: no lane.)

The planner routes by policy. Each lane scales on its own lag (topic 07 for autoscaling pitfalls).

**Why the fast lane still slowed.** Lanes isolate the queues and the consumers, but both lanes write to the **same Redis cluster**. Fifty accounts of 500,000 followers tweeting within a few seconds is 25 million deliveries; bulk workers, if unconstrained, push them as fast as Redis will accept, saturating shard CPU and raising latency for fast-lane writes and for timeline reads. Isolation that stops at the queue is not isolation. Fix: a **rate limiter on bulk-lane deliveries** (4.3) set so that bulk plus fast peak stays within Redis write capacity with headroom: bulk gets a budget (for example 400,000 deliveries/s), and the burst simply takes longer — 25 million / 400,000 = about 63 seconds, at the edge of its SLO, while the fast lane is untouched. Make the budget adaptive: lower it when Redis latency or fast-lane lag rises.

**Measure and alert.**
- Time-to-timeline per lane: `now - createdAtMs` when a task completes (p50, p99). This is the SLO; consumer lag in messages is a poor proxy because tasks differ in size.
- Lag in seconds per consumer group; planner lag separately (a stuck planner looks like healthy empty lanes).
- Redis command latency and CPU per shard; client queue depth; rejected or timed-out tasks.
- Fraction of guarded inserts that were skipped (inactive users): a sudden rise means evictions or a lost shard.

**Shed order.** Bulk lane first (slow it, then pause it); then deliveries to the least recently active users; then deepen reliance on pull for mid-size accounts by temporarily lowering the pull threshold (the policy is a switch, J5). Never shed the author's own timeline write or the read path.

#### K6. Splitting large fan-outs

**Task record.** `tweetId`, `authorId`, `createdAtMs`, and the follower ids themselves as a packed array (1,000 x 8 bytes = 8 KB before compression), plus a sequence number for observability. Embedding ids makes the task self-contained: a worker needs no call to the graph service, tasks can be retried long after the follower list has changed, and the cost in Kafka bytes is modest — 1.2 million deliveries/s x 8 bytes is about 10 MB/s. The alternative, tasks holding a cursor range that the worker resolves, saves bytes and re-adds a dependency and a consistency question.

**Key.** None. With a null key the producer spreads records across partitions (recent clients use a sticky strategy that fills a batch per partition before moving on), so one author's 800 tasks are distributed over all partitions and all workers. There is nothing to order (below), so there is nothing to key.

**Retry halfway.** Safe. Each of the 1,000 writes is `ZADD` of the same member with the same score: applying it twice leaves the set unchanged. The trim is also idempotent. So tasks need no progress tracking, no dedup table, and at-least-once delivery with whole-task retry is sufficient. Compare with topic 01, where consumers need a dedup record because their effects are not naturally idempotent. Designing the write to be idempotent and commutative is cheaper than tracking what has been done.

**Keying by `author_id`.** Every task of one tweet went to one partition and one consumer thread: a single author's fan-out was serialised while the rest of the fleet idled, and that partition's other authors queued behind it. A prolific account (a bot posting 50 times a second) pinned one partition permanently. This is the hot-key problem (topics 03, 07, 18) created for no reason: the ordering it "preserved" is irrelevant, because position in a timeline is decided by the score, not by arrival order. If tweet 2 is delivered before tweet 1, the sorted set still orders them correctly. Ask what ordering buys before paying for it.

#### K7. Deletes, unfollows, and blocks

**The race.** Fan-out for an 800,000-follower author takes tens of seconds on the bulk lane. A "remove" fan-out issued at second 2 runs on the same or another lane and is not ordered relative to the inserts:

| Follower | Insert task runs | Remove task runs | Result |
|---|---|---|---|
| F1 | t = 1 s | t = 3 s | removed (correct) |
| F2 | t = 9 s | t = 3 s | remove finds nothing; insert arrives later; **ghost entry** |

Forcing order (same partition, same key) reintroduces the serialisation problem of K6 and doubles the fan-out cost. For pull-mode authors there is no pushed entry to remove but in-JVM caches may still hold the id.

**Enforce at hydration.** The timeline holds ids only. Turning ids into tweets goes through the tweet cache and store, which know about deletion (a tombstone is cached so the store is not hit repeatedly), and through the viewer's block and mute sets. A deleted or blocked tweet is dropped there, every time, regardless of what any timeline cache contains. Cost: the read fetches a few more candidates than the page size to compensate for dropped entries, and one small per-viewer set lookup. A best-effort removal fan-out can still run to free slots, but it is an optimisation with no correctness role.

Tombstone ids can additionally be published to a small "recently deleted" set that read pods hold in memory, to cover the window before the tweet cache is updated.

**Unfollow.** The unfollowed account's entries remain in the user's sorted set. Filtering at read time against the current follow set (already needed for the merge) hides them; they age out as new entries arrive. Eagerly removing them means scanning 800 members and looking up each author — affordable as an asynchronous cleanup if empty-looking pages become a problem, unnecessary otherwise. The same applies to blocks: read-time filter is the guarantee, cleanup is optional.

#### K8. [Staff] Cache-tier failure

**Single failover.** Redis replication is asynchronous, so the promoted replica lacks whatever the old primary had acknowledged but not yet shipped — typically well under a second of writes for that shard's slots. Affected timelines are each missing a few recent tweets. You cannot tell exactly which entries are missing, though you know which slots and roughly which time window. Does it matter? For a candidate cache, almost never: a user with 800 entries is missing one or two. Options, in increasing cost: do nothing; replay the lanes for that window by resetting the fan-out consumer groups a few seconds back (safe, because tasks are idempotent — this is the payoff of K6); or mark the shard's keys as suspect for rebuild on next read. Replay is the proportionate answer. Requiring synchronous replication (`WAIT`) on every fan-out write would cost more than the problem is worth. Also expect `NOSCRIPT` after the failover (4.3).

**Zone loss: 10% of timelines gone.**
- First minute: reads for affected users find no key. Each gets the quick timeline, flagged degraded, and a rebuild request. Fan-out writes for those users are skipped by the guard, which is correct: they will be covered by the rebuild.
- Demand: perhaps 3 million affected users online within minutes, wanting 3 million rebuilds x 300 lookups = 900 million lookups. Run flat out, that would overwhelm the author-timeline and graph tiers and convert a partial outage into a total one.
- Control: the rebuild queue's fixed drain rate (K3). At 2,000 rebuilds/s the backlog clears in about 25 minutes, during which users see quick timelines. Prioritise users with active sessions; build shallow first. Watch the tiers being read and lower the rate if their latency moves.
- Replacement nodes must be in service, with slots assigned, before rebuilt keys have anywhere to go; rebuild admission is gated on that.

**Decided in advance.**
- Replicas placed in a different zone from their primaries, so a zone loss is a failover, not a data loss. One replica is the price of not having this conversation during an incident.
- Memory headroom so the surviving nodes can take promoted slots without evicting.
- A tested rebuild rate limit, with the quick-timeline fallback exercised regularly — not only during failures — so it is known to work and its load is understood.
- The lanes' ability to replay a time window as a standard runbook step.
- A stated position that the cache is rebuildable and what its loss costs in user-visible terms (minutes of degraded timelines), so nobody tries to make it durable under pressure.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| One tweet delays everyone's timelines | Unbounded work per event; very large account pushed | Hybrid: pull above a threshold derived from lane capacity; chunk the rest |
| Consumer group rebalancing after a large account tweets | One record = millions of sequential writes on the poll thread | Tasks of 1,000 followers, pipelined; planner/worker split |
| Fan-out pods OOM during a Redis blip | Unbounded client request queue or executor queue | Bounded queue, reject when disconnected, semaphore, short timeouts; let Kafka hold the backlog |
| Timeline shows one or two tweets | Write recreated an evicted key | Guarded insert (only if key exists); sentinel member; rebuild on missing key |
| Inactive users never evicted | Writes count as "use" for LRU | Expiry refreshed only on read; `volatile-ttl` |
| Timeline entries out of order or skipped when paging | 64-bit id used as a double score | Score = creation millis, member = id |
| Memory three times the estimate | Sorted sets above the listpack threshold use skiplist encoding | Raise the threshold (measure CPU) or pack members |
| Tweet missing after a returning user's rebuild | Rebuild created the key after reading sources | Create key first; rebuild as a union |
| Rebuild storm after an event or zone loss | Correlated cache misses, each costing hundreds of lookups | Single-flight, fixed-rate rebuild queue, quick timeline meanwhile |
| Fast lane slow despite separate topics | Lanes share Redis | Rate-limit the bulk lane to a capacity budget |
| One partition permanently lagging | Tasks keyed by author | No key: ordering is not needed because inserts commute |
| Deleted tweet reappears | Remove fan-out raced the insert fan-out | Enforce delete/block/mute at hydration |
| Tweets vanish when an account drops below the pull threshold | Readers stopped pulling before pushed history existed | Hysteresis and a grace period of "push and pull" |
| One Redis shard hot on reads | Very large account's recent-tweets key | Short-lived in-JVM cache of pull-mode authors |
