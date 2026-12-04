# 21 — Solution: Likes, Counters and Media Processing (Instagram)

Staff-level reference guide for `21-problem-likes-counters-media.md`. Question IDs (A1, J1, K1, ...) match the problem sheet. Scale figures are design assumptions, not published numbers.

**The one-paragraph answer:** The like row, with a primary key of `(media_id, user_id)`, is the only source of truth; a like is one idempotent `INSERT ... ON CONFLICT DO NOTHING`. The counter is a derived value maintained **write-behind**: row changes are captured from the database log into Kafka, an aggregator sums deltas per post in memory, and applies one increment per post per batch in a transaction that also advances a per-partition offset watermark, which makes redelivery harmless. Counts are served from a cache that holds absolute, versioned values. A repair job recounts quiet posts with a compare-and-set. Media processing is a checkpointed Pipeline of idempotent stages with deterministic output keys, run by separate bounded executors per workload class, claimed through leases with a fencing token.

---

## 1. High-level design

```
                Client apps
                    |
                    v
          +--------------------+
          |  API Gateway       |
          +----+----------+----+
               |          |
     likes / counts     uploads (resumable, direct to object store)
               v          v
 +------------------+   +------------------+        +----------------+
 | Engagement Svc   |   | Media Service    |------->| Object storage |
 | (stateless)      |   | (API + job rows) |        | originals,     |
 +---+----------+---+   +---------+--------+        | renditions     |
     |          |                 |                 +----------------+
 read counts   write like         | media_job rows (claimed with leases)
     v          v                 v
 +--------+  +-----------------------------+   +---------------------------+
 | Redis  |  | PostgreSQL, 64 clusters,    |   | Media workers             |
 | count  |  | 4,096 logical shards by     |   |  photo pool (CPU-bound)   |
 | cache  |  | media_id                    |   |  transfer pool (I/O)      |
 +---^----+  |  media_like, media_counter, |   |  video -> transcoder fleet|
     |       |  counter_watermark, media   |   +-------------+-------------+
     |       +--------------+--------------+                 |
     |                      | WAL (insert = +1, delete = -1) | MediaPublished
     |                      v                                v  (outbox, see 01)
     |       +-----------------------------+   +---------------------------+
     |       | CDC connector per cluster   |   | Kafka: media.events       |
     |       +--------------+--------------+   +---------------------------+
     |                      v
     |       +-----------------------------+
     |       | Kafka: media.like.deltas    |
     |       | 256 partitions, partition = |
     |       | logical shard % 256         |
     |       +---+-----------+---------+---+
     |           |           |         |
     |           v           v         v
     |   Counter         User-likes   Like notifications
     +-- aggregator      read model   (coalesced)
         (batch, watermark)
```

### Write flow: like

1. `PUT /v1/media/{id}/likes/me`. Engagement Service routes by the shard bits embedded in `media_id`.
2. One statement, autocommit: `INSERT INTO media_like ... ON CONFLICT DO NOTHING`. One row affected means a new like; zero means it already existed. Respond immediately with `viewerHasLiked: true`.
3. The CDC connector reads the insert from the WAL and produces a delta to `media.like.deltas`. A conflict that inserted nothing writes no row change, so it produces no delta. Unlike is a `DELETE` and yields a −1 the same way.
4. The counter aggregator polls a batch (about every 500 ms), nets the deltas per `media_id`, and in **one transaction on that partition's database cluster** locks the partition's watermark row, drops records at or below it, applies the summed deltas, and advances the watermark.
5. After commit it writes the new absolute `(count, version)` to Redis with a set-if-newer script.

### Read flow: counts

1. Feed asks for counts of about 50 posts: pipelined Redis reads, with a one-second in-process cache in front for the hottest keys.
2. A miss reads `media_counter` from a replica (coalesced per key; see topic 06 for stampede control) and populates Redis with set-if-newer.
3. `viewerHasLiked` comes from the user-likes read model (one query on the viewer's shard) overlaid with the client's own pending actions.

### Write flow: media

1. Client uploads bytes directly to object storage through a resumable upload, then calls `POST /v1/media` with a client token.
2. Media Service inserts `media` (status `PROCESSING`) and a `media_job` row in one transaction and returns 202.
3. A worker with free capacity claims the job (lease plus attempt number), runs the pipeline stages, checkpointing each, and finally performs a conditional `PROCESSING -> PUBLISHED` transition with an outbox event in the same transaction.

---

## 2. Low-level design

### API contracts

```
PUT    /v1/media/{mediaId}/likes/me
200:   { "mediaId": 88121, "viewerHasLiked": true,  "changed": true }
200:   { "mediaId": 88121, "viewerHasLiked": true,  "changed": false }   # already liked

DELETE /v1/media/{mediaId}/likes/me
200:   { "mediaId": 88121, "viewerHasLiked": false, "changed": true }

GET    /v1/media/counters?ids=88121,88122,...                            # up to 100 ids
200:   { "counters": [ { "mediaId": 88121, "likeCount": 10482113, "version": 90211 } ] }

GET    /v1/media/{mediaId}/likers?after=<userId>&limit=50                # keyset pagination

POST   /v1/media/uploads                    -> 201 { "uploadId": "...", "uploadUrl": "..." }
POST   /v1/media
Body:  { "uploadId": "...", "clientToken": "<uuid>", "type": "PHOTO", "caption": "..." }
202:   { "mediaId": 88121, "status": "PROCESSING" }
GET    /v1/media/{mediaId}                  -> { "status": "PUBLISHED", "renditions": [ ... ] }
```

Likes are `PUT` and `DELETE` on a resource, never a toggle (J6).

### Schemas (PostgreSQL, per logical shard unless noted)

```sql
-- Source of truth. The primary key is the uniqueness guarantee and the only index.
CREATE TABLE media_like (
    media_id    BIGINT      NOT NULL,
    user_id     BIGINT      NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (media_id, user_id)
);

-- Derived. Created with the media row at upload, so it always exists.
-- like_count is not indexed and fillfactor leaves room, so updates can stay heap-only (HOT).
CREATE TABLE media_counter (
    media_id       BIGINT PRIMARY KEY,
    like_count     BIGINT      NOT NULL DEFAULT 0,
    comment_count  BIGINT      NOT NULL DEFAULT 0,
    version        BIGINT      NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (fillfactor = 70);

-- One row per Kafka partition, in the cluster that partition maps to. Seeded when the topic is created.
CREATE TABLE counter_watermark (
    topic            VARCHAR(64) NOT NULL,
    kafka_partition  INT         NOT NULL,
    applied_offset   BIGINT      NOT NULL DEFAULT -1,
    PRIMARY KEY (topic, kafka_partition)
);

CREATE TABLE media (
    media_id        BIGINT PRIMARY KEY,
    owner_id        BIGINT      NOT NULL,
    client_token    UUID        NOT NULL,
    type            VARCHAR(8)  NOT NULL,              -- PHOTO | VIDEO
    status          VARCHAR(16) NOT NULL,              -- PROCESSING | PUBLISHED | REJECTED | FAILED
    original_key    TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,
    UNIQUE (owner_id, client_token)                    -- a retried create returns the same media
);

CREATE TABLE media_job (
    media_id      BIGINT PRIMARY KEY,
    job_class     VARCHAR(8)  NOT NULL,                -- PHOTO | VIDEO | BACKFILL
    priority      SMALLINT    NOT NULL DEFAULT 5,
    state         VARCHAR(12) NOT NULL DEFAULT 'PENDING',   -- PENDING | DONE | QUARANTINED
    attempt       INT         NOT NULL DEFAULT 0,      -- fencing token, incremented at claim
    owner         VARCHAR(64),
    lease_until   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_media_job_claim ON media_job (job_class, priority, created_at)
    WHERE state = 'PENDING';

CREATE TABLE media_step (                              -- pipeline checkpoints
    media_id   BIGINT      NOT NULL,
    stage      VARCHAR(32) NOT NULL,
    state      VARCHAR(8)  NOT NULL,                   -- DONE | SKIPPED
    output     JSONB,
    attempt    INT         NOT NULL,
    PRIMARY KEY (media_id, stage)
);

CREATE TABLE media_rendition (
    media_id    BIGINT      NOT NULL,
    profile     VARCHAR(24) NOT NULL,                  -- 'jpg_1080', 'h264_720p', ...
    object_key  TEXT        NOT NULL,                  -- deterministic: media/{id}/{profile}
    bytes       BIGINT      NOT NULL,
    PRIMARY KEY (media_id, profile)
);
```

User-likes read model (separate store, sharded by `user_id`, built from the delta stream):

```sql
CREATE TABLE user_like (
    user_id     BIGINT      NOT NULL,
    media_id    BIGINT      NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (user_id, media_id)
);
CREATE INDEX ix_user_like_recent ON user_like (user_id, created_at DESC);   -- "posts I liked"
```

### Key classes: Pipeline

```java
/** One processing step. Implementations must be idempotent: same input, same output keys. */
public interface MediaStage {
    String name();
    boolean required();                               // false: failure is recorded and the pipeline continues
    StageOutput run(MediaContext ctx) throws Exception;
}

/** Immutable context; each stage contributes its output for later stages. */
public record MediaContext(long mediaId, MediaType type, String originalKey,
                           Map<String, StageOutput> outputs) {
    public MediaContext with(String stage, StageOutput out) {
        var copy = new HashMap<>(outputs);
        copy.put(stage, out);
        return new MediaContext(mediaId, type, originalKey, Map.copyOf(copy));
    }
}

@Component @Order(30)
final class PhotoRenditionStage implements MediaStage {
    private final ObjectStore store;
    private final ImageResizer resizer;
    private final RenditionRepository renditions;

    @Override public String name() { return "photo-renditions"; }
    @Override public boolean required() { return true; }

    @Override
    public StageOutput run(MediaContext ctx) throws Exception {
        List<String> keys = new ArrayList<>();
        for (RenditionProfile p : RenditionProfile.photoProfiles()) {
            String key = "media/" + ctx.mediaId() + "/" + p.id();            // deterministic, not random
            try (InputStream in = store.open(ctx.originalKey())) {
                store.put(key, resizer.resize(in, p));                       // overwrite on retry: harmless
            }
            renditions.upsert(ctx.mediaId(), p.id(), key);                   // ON CONFLICT (media_id, profile) DO UPDATE
            keys.add(key);
        }
        return StageOutput.of("keys", keys);
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Like store | PostgreSQL, 4,096 logical shards by `media_id` on 64 clusters | The primary key gives uniqueness and tells the writer whether the row was new, which is what makes exact deltas possible | **Shard by `user_id`**: uniqueness still works, but "who liked" and recounts become scatter-gather. **Cassandra/ScyllaDB**: cheaper at 820 TB and a legitimate choice at this size (A6), but a write is an upsert that cannot say "new or existing" without a lightweight transaction, so counters become approximate by construction |
| Counter maintenance | Write-behind: CDC on `media_like` to Kafka, batch aggregator | Removes the hot row; one update per post per flush regardless of like rate | **Synchronous update in the like transaction**: serialises all likes of a post on one row lock (K1). **`count(*)` on read**: 1.5M reads/s over rows numbering up to millions per post. **Redis `INCR` as source of truth**: asynchronous replication loses acknowledged increments on failover; a timed-out `INCR` cannot be retried safely |
| Change capture | CDC on the like table itself (the row change is the event) | No dual write and no second insert per like | **Outbox row per like** (topic 01): correct, doubles write volume at 150,000/s for no gain here. Cost of the choice: the event shape is coupled to the table shape |
| Idempotent apply | Offset watermark stored in the same transaction as the counter updates | Makes batched, non-idempotent increments effectively-once under redelivery | **Dedup table per event** (topic 01): 4.5B rows a day to deduplicate a +1. **Kafka transactions**: do not cover the database write (topic 08) |
| Count cache | Redis, absolute value plus version, set-if-newer | 1.5M reads/s; any writer can repair it; replays are harmless | **`INCR` in the cache**: on a missing key it starts from zero and shows "1 like" on a post with ten million |
| Media job hand-off | Job rows claimed with `FOR UPDATE SKIP LOCKED`, lease and attempt number | Minutes-long work with explicit ownership, priorities and pull-based backpressure | **Process inside a Kafka listener**: long work breaks the poll loop (topic 01). **Managed queue with visibility timeout**: equally valid; you still need the fencing token |
| Media executors | Fixed CPU pool sized to cores for image work; virtual threads behind a semaphore for transfers; video on a dedicated transcoder fleet | Mixed workloads cannot starve each other; memory is bounded | **One shared pool** (J1) |
| Media storage | Object storage; originals on an erasure-coded cold tier after 30 days | Exabyte-scale durability at tolerable cost | Keeping originals on triple-replicated hot storage |

---

## 4. Production code and configuration

### 4.1 Like and unlike: one statement each

```java
@Service
public class LikeService {
    private final ShardRouter shards;                 // media_id -> JdbcClient for the owning cluster

    public LikeResult like(long mediaId, long userId) {
        int inserted = shards.forMedia(mediaId).sql("""
                INSERT INTO media_like (media_id, user_id)
                VALUES (:mediaId, :userId)
                ON CONFLICT (media_id, user_id) DO NOTHING
                """)
            .param("mediaId", mediaId).param("userId", userId)
            .update();
        return new LikeResult(mediaId, true, inserted == 1);
    }

    public LikeResult unlike(long mediaId, long userId) {
        int deleted = shards.forMedia(mediaId).sql("""
                DELETE FROM media_like WHERE media_id = :mediaId AND user_id = :userId
                """)
            .param("mediaId", mediaId).param("userId", userId)
            .update();
        return new LikeResult(mediaId, false, deleted == 1);
    }
}
```

No `@Transactional`, no read-then-write, no counter. A single statement is atomic, holds a connection for about a millisecond, and is safe to retry.

### 4.2 Counter aggregator: batch, net, apply with a watermark

```java
@Component
class LikeDeltaListener {
    private final CounterBatchApplier applier;

    @KafkaListener(topics = "media.like.deltas", groupId = "like-counter", batch = "true")
    public void onBatch(List<ConsumerRecord<Long, LikeDelta>> records) {
        records.stream()
               .collect(Collectors.groupingBy(ConsumerRecord::partition, TreeMap::new, Collectors.toList()))
               .forEach(applier::apply);              // a thrown exception redelivers the whole batch: safe
    }
}

@Component
class CounterBatchApplier {
    private static final String TOPIC = "media.like.deltas";
    private final ShardRouter shards;
    private final CountCache cache;

    void apply(int partition, List<ConsumerRecord<Long, LikeDelta>> records) {
        ShardCluster cluster = shards.forPartition(partition);          // partition % 64, by construction
        long batchMax = records.get(records.size() - 1).offset();

        List<CounterValue> updated = cluster.tx().execute(status -> {
            JdbcClient db = cluster.jdbc();

            // 1. Lock this partition's watermark. Serialises a zombie consumer against the new owner.
            long applied = db.sql("""
                    SELECT applied_offset FROM counter_watermark
                     WHERE topic = :t AND kafka_partition = :p FOR UPDATE
                    """).param("t", TOPIC).param("p", partition).query(Long.class).single();
            if (batchMax <= applied) return List.<CounterValue>of();    // entire batch is a redelivery

            // 2. Net the deltas per post, ignoring anything already applied.
            Map<Long, Long> net = new TreeMap<>();
            for (var r : records) {
                if (r.offset() > applied) net.merge(r.key(), (long) r.value().delta(), Long::sum);
            }
            net.values().removeIf(d -> d == 0);                         // like + unlike in one batch

            // 3. One statement for the whole batch; returns the new absolute values for the cache.
            List<CounterValue> out = net.isEmpty() ? List.of() : db.sql("""
                    UPDATE media_counter c
                       SET like_count = GREATEST(c.like_count + t.delta, 0),
                           version    = c.version + 1,
                           updated_at = now()
                      FROM unnest(CAST(:ids AS bigint[]), CAST(:deltas AS bigint[])) AS t(media_id, delta)
                     WHERE c.media_id = t.media_id
                    RETURNING c.media_id, c.like_count, c.version
                    """)
                .param("ids", net.keySet().toArray(Long[]::new))
                .param("deltas", net.values().toArray(Long[]::new))
                .query(CounterValue.class).list();

            // 4. Advance the watermark in the same transaction.
            db.sql("""
                    UPDATE counter_watermark SET applied_offset = :o
                     WHERE topic = :t AND kafka_partition = :p
                    """).param("o", batchMax).param("t", TOPIC).param("p", partition).update();
            return out;
        });

        cache.putIfNewer(updated);                    // after commit; best effort; self-healing (A4)
    }
}
```

Notes:
- Array parameter binding depends on the driver and Spring version; if it does not bind directly, create the arrays with `Connection.createArrayOf("bigint", ...)`.
- `GREATEST(..., 0)` prevents a negative count from being displayed. A clamp firing is evidence of drift, so count how often the unclamped value would have been negative and alert on it.
- The `LikeDelta` passed to the listener is derived from the change event: insert is +1, delete is −1, and **snapshot records are ignored** (K3).

### 4.3 Consumer configuration

```yaml
spring:
  kafka:
    consumer:
      group-id: like-counter
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 5000
      fetch-min-size: 64KB            # with fetch-max-wait, gives a natural ~500 ms flush cadence
      fetch-max-wait: 500ms
      key-deserializer: org.apache.kafka.common.serialization.LongDeserializer
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 60000
    listener:
      type: batch
      ack-mode: batch
      concurrency: 8
```

On the producing side the connector re-keys each change to `media_id` and a partitioner maps the id's shard bits to a partition (`logical shard % 256`), so every partition belongs to exactly one database cluster (`partition % 64`). The exact connector options for re-keying and for a custom partitioner depend on the connector version; verify them rather than copying from memory.

### 4.4 Set-if-newer for the count cache

```lua
-- KEYS[1] = cnt:{mediaId}   ARGV[1] = count   ARGV[2] = version   ARGV[3] = ttl seconds
local cur = redis.call('HGET', KEYS[1], 'v')
if cur == false or tonumber(cur) < tonumber(ARGV[2]) then
  redis.call('HSET', KEYS[1], 'c', ARGV[1], 'v', ARGV[2])
  redis.call('EXPIRE', KEYS[1], ARGV[3])
  return 1
end
return 0
```

### 4.5 Media executors and pull-based claiming

```java
@Configuration
class MediaExecutors {

    /** CPU-bound image work: one thread per core, tiny queue, reject rather than buffer. */
    @Bean
    ThreadPoolTaskExecutor photoCpuExecutor() {
        int cores = Runtime.getRuntime().availableProcessors();      // reflects the container CPU limit
        var ex = new ThreadPoolTaskExecutor();
        ex.setThreadNamePrefix("photo-cpu-");
        ex.setCorePoolSize(cores);
        ex.setMaxPoolSize(cores);
        ex.setQueueCapacity(cores);                                  // bounded; default is unbounded
        ex.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        ex.setWaitForTasksToCompleteOnShutdown(true);
        ex.setAwaitTerminationSeconds(30);
        return ex;
    }

    /** I/O-bound transfers: virtual threads, concurrency capped explicitly. */
    @Bean ExecutorService transferExecutor() { return Executors.newVirtualThreadPerTaskExecutor(); }
    @Bean Semaphore transferPermits() { return new Semaphore(64); }
}

@Component
class PhotoJobPoller {
    private final ThreadPoolTaskExecutor photoCpuExecutor;
    private final MediaJobRepository jobs;
    private final MediaPipeline pipeline;
    private final String workerId = System.getenv("POD_NAME");
    private volatile boolean draining;

    @Scheduled(fixedDelay = 100)
    void poll() {
        if (draining) return;
        var pool = photoCpuExecutor.getThreadPoolExecutor();
        int free = pool.getMaximumPoolSize() - pool.getActiveCount() - pool.getQueue().size();
        if (free <= 0) return;                                       // backpressure: do not claim what you cannot run
        for (ClaimedJob job : jobs.claim("PHOTO", workerId, free)) { // carries mediaId and attempt, never bytes
            photoCpuExecutor.execute(() -> pipeline.run(job));
        }
    }

    @PreDestroy
    void drain() { draining = true; }                                // in-flight jobs finish or release their lease
}
```

```sql
-- claim: increments the fencing token before any work is done
UPDATE media_job j
   SET owner = :worker, attempt = j.attempt + 1, lease_until = now() + interval '2 minutes'
 WHERE j.media_id IN (
        SELECT media_id FROM media_job
         WHERE state = 'PENDING' AND job_class = :jobClass AND lease_until < now()
         ORDER BY priority, created_at
         LIMIT :n
         FOR UPDATE SKIP LOCKED)
RETURNING j.media_id, j.attempt;
```

### 4.6 Checkpointed pipeline with fencing and exactly-once publish

```java
@Component
class MediaPipeline {
    private static final int MAX_ATTEMPTS = 3;
    private final List<MediaStage> stages;            // injected in @Order
    private final MediaStepRepository steps;
    private final MediaJobRepository jobs;
    private final MediaPublisher publisher;
    private final MediaContextLoader contexts;

    void run(ClaimedJob job) {
        if (job.attempt() > MAX_ATTEMPTS) { jobs.quarantine(job.mediaId()); return; }   // poison media (J2)

        MediaContext ctx = contexts.load(job.mediaId());             // includes outputs of completed stages
        for (MediaStage stage : stages) {
            if (ctx.outputs().containsKey(stage.name())) continue;   // resume, do not redo
            try {
                StageOutput out = stage.run(ctx);
                // Fenced checkpoint: inserts only if this worker's attempt is still the current one.
                if (!steps.markDone(job.mediaId(), stage.name(), out, job.attempt())) return;   // lease lost
                ctx = ctx.with(stage.name(), out);
            } catch (NonRetryableMediaException e) {
                jobs.reject(job.mediaId(), e.reason());              // corrupt file, policy violation
                return;
            } catch (Exception e) {
                if (stage.required()) { jobs.release(job.mediaId(), job.attempt()); return; }   // retried later
                steps.markSkipped(job.mediaId(), stage.name(), job.attempt());
            }
        }
        publisher.publish(job.mediaId(), job.attempt());
    }
}

@Component
class MediaPublisher {
    private final JdbcClient db;
    private final OutboxRepository outbox;

    @Transactional
    public void publish(long mediaId, int attempt) {
        int changed = db.sql("""
                UPDATE media SET status = 'PUBLISHED', published_at = now()
                 WHERE media_id = :id AND status = 'PROCESSING'
                   AND EXISTS (SELECT 1 FROM media_job WHERE media_id = :id AND attempt = :attempt)
                """).param("id", mediaId).param("attempt", attempt).update();
        if (changed == 0) return;                                    // already published, or we were fenced out
        db.sql("UPDATE media_job SET state = 'DONE' WHERE media_id = :id").param("id", mediaId).update();
        outbox.save(OutboxRecord.of("media", mediaId, "MediaPublished"));   // post count, fan-out, pushes hang off this
    }
}
```

The only non-repeatable effects (profile post count, follower notification, feed fan-out) are driven by one `MediaPublished` event that exists if and only if the conditional transition changed a row. Consumers deduplicate by event id (topic 01).

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Sharding the like store

| Key | Good | Bad |
|---|---|---|
| `media_id` | Uniqueness, "who liked", the counter and its repair are all on one shard; the like write needs no lookup | "Did the viewer like these 50 posts" touches up to 50 shards; "posts I liked" is a scatter |
| `user_id` | Viewer-centric queries are one shard | "Who liked" and recount are scatter-gather across every shard; the counter is not co-located with its rows |

**Choose `media_id`** for the source of truth: the invariant (one like per user per post) and the derived counter are both about the post. Then build the viewer-centric view as a **read model** from the same delta stream: `user_like` keyed by `user_id`.

- **Who liked this post:** range scan on the primary key with keyset pagination (`WHERE media_id = ? AND user_id > ? ORDER BY user_id LIMIT 50`). The order is by user id, not recency; a small "recent likers" list per post in Redis covers the "liked by X and others" line.
- **Posts this user liked:** `user_like` by `(user_id, created_at DESC)`.
- **Has the viewer liked these 50 posts:** one query on the viewer's shard: `WHERE user_id = ? AND media_id = ANY(?)`. It lags by about a second, so the client overlays its own recent actions, and the Engagement Service also writes the viewer's last few likes to a short-TTL per-user Redis set on the write path as a best-effort bridge. If that bridge fails, the worst case is a heart that looks empty for a second after a refresh.

#### A2. Where the count lives

| Option | Verdict |
|---|---|
| `count(*)` on read | Exact and impossible: 1.5M reads/s, each scanning up to millions of index entries |
| Counter row updated in the like transaction | Exact, simple, and it turns every post's likes into a queue on one row lock (K1). Fine for a small product; fatal for one viral post |
| Asynchronous counter | Chosen. The like write touches only its own row; the counter trails by a second or two |

The consistency contract, per audience:

- **The viewer who tapped like:** strongly consistent, from the like row. The API response is authoritative for `viewerHasLiked`, and the client adds one to the number it is displaying. The viewer never waits for the counter.
- **Everyone else:** eventually consistent, at most 5 seconds stale at p99, served from the cache. Counts above ten thousand are displayed abbreviated ("10.4M"), so a drift of 0.01% is invisible.
- **Creator insights, ranking features, anything involving money:** not the counter. These come from the like rows or the immutable delta log, deduplicated and aggregated in batch, with their own reconciliation (K4).

Stating that the three audiences need three different guarantees is the Staff-level part of this answer.

#### A3. The celebrity post

| Component | At 20,000 likes/s on one post | Verdict |
|---|---|---|
| Like-row insert | All 20,000/s land on one logical shard, so one physical cluster goes from about 2,300/s (150,000 / 64) to about 22,000/s. The rows are distinct, so there are no row-lock conflicts, but they share one index key range (page latch contention), the commit rate depends on group commit, and replicas apply the log serially and fall behind | **At risk.** It eats the cluster's headroom and degrades every other post on it |
| Change capture | One more 20,000 events/s through that cluster's single-threaded connector | Watch lag; usually within capacity |
| Kafka partition | 20,000 x about 100 bytes = 2 MB/s on one partition | Fine |
| Counter update | 10,000 deltas per 500 ms batch collapse into **one** row update | Fine; this is what write-behind buys |
| Count cache | One key read perhaps hundreds of thousands of times per second: a hot key on one Redis shard | At risk; fix with a one-second in-process cache on API pods (jittered) |
| Like notifications | A consumer doing one push per like makes 20,000 calls/s for one user and delays every other post on that partition | **Broken unless coalesced** (K6) |

**Hot-media mode for the insert path.** A detector (follower count of the owner at publish time, plus a top-k sketch on like rate) flags a post as hot. For flagged posts the Engagement Service stops writing to the database directly: it produces the like intent to Kafka with `acks=all` and returns. A batch writer inserts 1,000 rows per statement with `ON CONFLICT DO NOTHING`, turning 20,000 commits per second into about 20. The cost: the API cannot say whether the like was new, and read-your-writes for the viewer relies on the client overlay and the per-user recent set. The counter path is unchanged because deltas still come from the row changes. This satisfies requirement 6: the hot post is isolated behind a log and drains at a rate the cluster chooses.

#### A4. Count read path

- **Structure:** `cnt:{mediaId}` holds `count` and `version`. TTL of an hour for quiet posts, refreshed on write.
- **Writer:** the aggregator, after its database commit, with the set-if-newer script in section 4.4. Readers populate on a miss with the same script, so a slow reader holding an old value cannot overwrite a newer one.
- **Batching:** the feed asks for about 50 counts; group keys by Redis slot and pipeline.
- **Near cache:** a one-second in-process cache for the hottest keys removes the hot-key problem and most network round trips. Staleness budget: about 0.5 s batch + 1 s near cache, comfortably inside 5 s.
- **Why not `INCR`:** it is not idempotent (a timed-out `INCR` may or may not have applied, and a redelivered batch increments twice); and on a missing key Redis starts from zero, so after an eviction or node replacement the next `INCR` creates a key saying a ten-million-like post has one like. An absolute value with a version can be written any number of times by anyone and converges.
- **After a node is replaced:** keys are gone, readers miss, load the absolute value from a replica, and repopulate. To prevent the miss storm from hitting the database at 1.5M/s, coalesce per key and cap the fallback concurrency (topic 06). Serving "no count" for a moment is an acceptable degraded mode; serving a wrong count is not.

#### A5. Single points of failure

| Component | What users see when it fails | What makes it a non-event |
|---|---|---|
| CDC connector (one per cluster) | Likes still succeed and hearts stay filled; counts on that cluster's posts freeze | Restart resumes from the stored log position (duplicates are absorbed by the watermark only if offsets are preserved; a re-snapshot must be filtered, K3). Alert on capture lag. Cap retained WAL so a dead connector cannot fill the primary's disk (topic 01) |
| Counter aggregator | Counts freeze, then catch up | Stateless; any instance resumes from committed offsets and the watermark. Alert on lag in seconds |
| Count cache | Slower reads, load on replicas | Replicated cluster, near cache, coalesced and rate-limited fallback, and the ability to omit counts |
| Moderation dependency | Uploads stay in "processing" | Timeout and circuit breaker (topic 02). It is a `required` stage by policy, so the pipeline waits and retries; the job backlog is the buffer. A fail-open option for trusted accounts is a product decision, not an engineering default |
| Object storage | Uploads and rendition reads fail | Multi-zone storage with CDN caching for reads; uploads are resumable so clients continue when it returns |
| A like shard primary | Likes for 1/64 of posts fail for the failover window | Synchronous standby, automated failover; the client retries a `PUT`, which is idempotent |

#### A6. Storage growth

**Like rows (820 TB before replication, about 2.5 PB with three copies).** They cannot be dropped: uniqueness, unlike, and `viewerHasLiked` all need the row for as long as the post is visible. What can change is where they live:

- Likes on a post arrive almost entirely in its first days. Move like rows of posts older than a few months to a cheaper tier with the same key (compressed, larger shards, slower disks), with the router choosing the tier by the timestamp embedded in `media_id`.
- At this size it is honest to say a log-structured wide-column store is the better engine for the cold tier, and arguably for everything: tiny rows, append-mostly, strong compression. The price is losing "was this insert new" (K2) and therefore accepting counters that are approximate and repaired. A defensible end state: PostgreSQL for recent posts where exact deltas matter, a wide-column store for the long tail where the count is effectively frozen.

**Media.** Originals move to an erasure-coded cold tier after 30 days (about 1.4x overhead instead of 3x). Precompute only the renditions the clients actually request; generate rare sizes on demand at the origin and let the CDN cache them. Renditions are derived data: they can be regenerated from the original, which is what makes aggressive tiering safe.

#### A7. [Staff] Migrating the counter

1. **Shadow column.** Add `like_count_v2`. Deploy change capture and the aggregator writing only to `v2`. The synchronous path keeps maintaining `like_count`; readers still use it.
2. **Seed.** Copy `like_count` into `like_count_v2` per post in small batches. The copy is not aligned with the stream position, so a post that received a like at the instant of its copy can be off by one or two. Accept that: it is bounded, and step 3 removes it.
3. **Converge and verify.** Run the repair job (K4) against `v2`. Continuously compare `v1`, `v2` and sampled exact counts on quiet posts, and publish the agreement rate. Gate on, say, 99.99% agreement and zero growth in the disagreement set over a week.
4. **Cut reads over** by flag, by cohort. Both counters are still maintained, so rollback is flipping the flag.
5. **Stop the synchronous update** (remove it from the like transaction). This is the step that actually removes the hot row. Keep `v1` frozen for a release.
6. **Drop** the old column and code.

If exactness during the seed matters, copy each row while holding its row lock, record a log position, and apply only deltas whose transaction **committed** after that position. Compare on commit position, not on the position of the individual row change: a like transaction can write its row before the copy and commit after it. This is harder to get right than "seed approximately, then repair", which reuses machinery you need anyway.

Because the hot-row risk exists throughout phases 1–4, add an interim escape: for posts flagged hot, skip the synchronous update and read `v2` immediately.

### Java, Spring Boot, and concurrency

#### J1. One executor for everything

**The three symptoms.**

- **The pool never grows past 8.** A `ThreadPoolExecutor` adds threads beyond the core size only when its queue is full. `ThreadPoolTaskExecutor`'s default queue capacity is effectively unbounded, so the queue never fills and `maxPoolSize = 64` is dead configuration.
- **Photos wait minutes.** Videos take 30 s each. Eight videos occupy all eight threads, and the pool then completes 8 / 30 = 0.27 tasks per second. Photos arriving at, say, 300/s per pod queue behind them in FIFO order.
- **`OutOfMemoryError`.** Each queued task captured the upload as a `byte[]`. At 300 photos/s x 2 MB the queue pins 600 MB of new heap per second. The collector cannot free any of it; the pod dies within seconds of the first stall.

**Sizing rules.**

- CPU-bound: threads = cores available to the container. More threads add context switching and, under a CPU limit, throttling (topic 01, J7). An 8-core pod resizing photos at 200 ms each does about 8 / 0.2 = 40 photos/s; that number, not a guess, sets the fleet size: 3,500/s peak / 40 = about 90 pods plus headroom.
- I/O-bound: threads = cores x target utilisation x (1 + wait time / compute time). A transfer stage with 180 ms waiting and 20 ms computing: 8 x 1 x (1 + 9) = 80. With virtual threads you skip the pool and express the same limit as a semaphore, sized by what the downstream can take rather than by threads.

**Redesign (section 4.5).**

- Separate executors per workload class, so a slow class cannot starve a fast one (the Bulkhead idea, topic 06). Video goes to its own fleet entirely.
- Bounded queues. A bounded queue forces the question "what happens when it is full" to be answered on purpose.
- Tasks carry a reference (the media id), never the bytes.
- **Backpressure is pull-based:** a worker claims only as many jobs as it has free slots. Excess work waits as rows in `media_job`, which is durable, observable (queue age is a metric), and prioritisable. Avoid `CallerRunsPolicy` here: it would run image processing on the scheduler or listener thread and stall it.

Metrics: time a task waits in the queue versus time it runs, active threads, job age by class. General thread-starvation traps (`@Async` defaults, the common pool, nested blocking) are topic 04.

#### J2. One image kills a pod

**Why 3 MB needs gigabytes.** Decoding produces a bitmap of width x height x bytes per pixel, unrelated to file size. A 12-megapixel photo is 4,000 x 3,000 x 4 = 48 MB. A crafted or accidental 30,000 x 30,000 image is 900 megapixels x 4 = 3.6 GB, and compresses to a few megabytes if it is mostly one colour.

**Bounding memory.**

- Read the dimensions from the header without decoding (with `ImageIO`, the reader's `getWidth`/`getHeight`), and reject above a pixel limit, for example 50 megapixels. Reject by byte size and declared format as well.
- When the target is smaller than the source, decode subsampled rather than decoding fully and scaling down.
- Stream from object storage; do not hold the compressed bytes and the bitmap and the output together longer than needed.
- Cap concurrency by memory as well as by cores: a 4 GB heap with a 2 GB budget for images at 100 MB peak each allows about 20, whatever the core count says.
- If a native library does the work, its memory is outside the Java heap: the container is killed by the kernel with no Java exception. Size the container for heap plus native, and see topic 08 for diagnosing off-heap growth.

**Why it spreads, and what stops it.** The job is at-least-once. The pod dies, the lease expires, another worker claims the same job and dies the same way. With enough workers the poison job tours the fleet. The stop is an **attempt counter incremented at claim time, before any work**, with a cap: after three attempts the job is quarantined for inspection instead of being offered again (section 4.6). Incrementing after the work is useless, because a crash never reaches that line. Add `-XX:+ExitOnOutOfMemoryError` so a pod that hits heap exhaustion dies cleanly instead of limping.

#### J3. Retried side effects

**The trace.** `notifyFollowers` takes longer than 2 s and throws a timeout. The notification service may well have processed the request: a timeout is an unknown outcome (topic 02). `@Retryable` re-runs the **whole method**:

- A new random key is generated and a second copy of the rendition is uploaded. The first becomes an orphan nobody references: the storage bill.
- A second `Rendition` row is saved.
- `incrementPostCount` runs again: the profile count.
- `notifyFollowers` is called again: the duplicate pushes.

Additionally, `@Retryable` without an explicit list retries on any exception, including ones that can never succeed (a corrupt image), five times each.

**Worst-case multiplication.** Retries at different layers multiply. If the HTTP client makes 3 attempts per call, `@Retryable` makes 5 calls, and the Kafka error handler delivers the record 10 times (the Spring Kafka default is of that order; see topic 04), one upload can produce 3 x 5 x 10 = 150 notification attempts. Retry at one layer, with a budget.

**The rewrite** (sections 2 and 4.6), step by step:

| Step | Made idempotent by |
|---|---|
| Store the rendition | Deterministic object key from `(mediaId, profile)`; a repeat overwrites the same object |
| Record the rendition | Upsert on `(media_id, profile)` |
| Count the post, notify followers | Not done here. Both hang off a single `MediaPublished` event written in the same transaction as a conditional `PROCESSING -> PUBLISHED` update that changes a row at most once |
| Progress | Checkpoint per stage, so a retry resumes after the last completed stage |
| Retry policy | Only on exceptions classified as transient; non-retryable failures reject the media |

Also check that the retry advice is actually applied: `@Retryable` is proxy-based and is bypassed by self-invocation exactly like `@Transactional` (topic 01, J2).

#### J4. Two workers, one video

**How it happens.**

1. The lease or visibility timeout (2 minutes) is shorter than the work (4 minutes), and the worker does not extend it.
2. The worker is paused (a long collection, CPU throttling, a stalled network mount), its lease expires, another worker claims the job, and the first resumes with no idea it lost ownership.
3. The trigger was delivered twice (consumer redelivery after a rebalance, a client retry of the create call) and nothing deduplicated the job row. Here the `media_id` primary key on `media_job` and the unique `(owner_id, client_token)` prevent it.

**The claim.**

- A lease with heartbeats: a background task extends `lease_until` every 30 seconds while the work runs.
- A **fencing token**: `attempt`, incremented in the claim statement. Every write that matters (checkpoint, publish) is conditional on `attempt` still being the current one.

**Why the lease alone is not enough:** a lease is a claim about time, and the holder checks it with its own clock, before the write. Between the check and the write, anything can pause the process. Only the store that accepts the write can reliably reject a stale owner, which is what the conditional on `attempt` does. Deterministic output keys make the residual double work wasteful rather than harmful.

**On SIGTERM:** stop claiming; let short jobs finish within the grace period; for long jobs, release the lease explicitly (`lease_until = now()`) so another worker picks it up at once from the last checkpoint instead of after the lease runs out. Set the pod's termination grace period to cover a photo job, not a video.

#### J5. Pattern selection

**Pipeline** (sections 2 and 4.6): an ordered list of `MediaStage` beans. The runner, not the stages, owns iteration, checkpointing, error policy and fencing.

- **Adding alt-text:** a new `@Component` implementing `MediaStage` with `required() == false` and an `@Order`. No other stage changes. If it fails, the runner records `SKIPPED` and continues; a later backfill can run just that stage.
- **Adding a codec:** a new rendition profile handled by the video stage, or a new stage. Existing media are covered by the backfill in K7.
- **Checkpointing:** one `media_step` row per completed stage, keyed `(media_id, stage)`, holding the stage's output (object keys, detected labels). The bulky artefacts are in object storage under deterministic keys; the row is the pointer. A restarted pipeline loads the rows into the context and skips those stages.
- **Stages are stateless singletons**; everything per-media is in the immutable context, which makes them safe to run concurrently and easy to test.

**Pipeline versus Chain of Responsibility.** In a chain, each handler decides whether to handle the request and whether to pass it on; typically one handler "wins" or any can stop the chain (validation and authorisation chains, topics 04 and 07). In a pipeline, **every** stage runs, in order, and each transforms or enriches the data for the next. Media processing is a pipeline: there is no notion of one stage handling the upload instead of another. The moderation stage can stop processing, but that is an outcome of the pipeline (reject), not a routing decision.

#### J6. The like endpoint

**Without a unique constraint.** Both requests run `exists` under `READ COMMITTED` before either has committed; both see nothing; both insert; the counter goes up by two. A later unlike deletes both rows and decrements once. The count is now permanently one too high.

**With a unique constraint.** The second insert blocks on the first's uncommitted index entry, then fails with a unique violation when the first commits. The user gets a 500 for a successful like, and the client retries.

**Why "catch and carry on" fails on PostgreSQL.** A failed statement puts the whole transaction into an aborted state; every subsequent statement fails until rollback ("current transaction is aborted"). You cannot catch the exception and continue to the counter update in the same transaction without a savepoint. Spring will also have marked the transaction rollback-only depending on where the exception crossed a proxy (topic 02). The fix is not to raise the error in the first place: `ON CONFLICT DO NOTHING` and read the affected-row count.

**Why a toggle is a design error.** A toggle's effect depends on current state, so it is not idempotent. A mobile client that times out and retries flips the like back. `PUT` (ensure liked) and `DELETE` (ensure not liked) can be retried forever.

**Like, unlike, like in one second.** Three requests on a flaky connection can arrive out of order or be retried late, leaving the final state as "unliked" although the user ended on "liked". Each request is individually idempotent; the sequence is not ordered. Fix at the client: serialise requests per post and debounce, sending only the final desired state. If you must defend on the server, carry a client timestamp or sequence per `(user, media)` and ignore older intents. The counter is unaffected in every ordering because deltas come only from actual row changes.

#### J7. [Staff] The in-memory buffer

**The race.** Between `e.getValue().sum()` and `pending.remove(key)`, a request thread that already holds the `LongAdder` (or obtains it from `computeIfAbsent` just before the remove) increments it. That increment was not included in the sum and the adder is then discarded. The loss is silent and proportional to traffic, so it is worst on the hottest posts.

Swapping the whole map with an `AtomicReference` does not fix it either: a writer can read the old map reference just before the swap and increment after the flusher has summed.

**Fix:** make both sides atomic per key on the map itself. Writers use `pending.merge(mediaId, 1L, Long::sum)`; the flusher takes each key with `pending.remove(key)`, which returns the value atomically. An increment either lands before the remove and is flushed, or after it and starts a fresh entry.

**What else goes wrong.**

- **Crash, kill, out-of-memory:** up to one second of increments per pod, gone, with no record that they existed.
- **Deploys:** every rolling restart loses the buffer unless shutdown flushes it, and a `@PreDestroy` flush races with requests still in flight unless the web server drains first.
- **Database error mid-flush:** in the original loop an exception aborts the iteration; entries already applied were removed, the rest wait. But if the update **timed out**, it may have applied, and the retained entry is applied again: a double count.
- **Database down for a minute:** the map grows without bound.
- **Scheduler:** Spring's default scheduler has one thread; a slow flush delays every other `@Scheduled` task in the application.

**When it is acceptable.** For counters where small loss is tolerated and a repair job exists (view counts, impressions), this is a reasonable, cheap design. It is not acceptable when the delta must match a durable fact.

**What the log-based buffer gives you.** The buffer is durable (the row change is in the database log and then in Kafka), the in-memory aggregation holds only what lies between a poll and a commit and is reconstructible, the apply is effectively-once through the watermark, and the same stream feeds other consumers. The price is the capture pipeline and its operations.

### Database, transactions, and Kafka

#### K1. The hot counter row

**Why one row limits throughput.** `UPDATE media_counter SET like_count = like_count + 1 WHERE media_id = ?` takes a row lock held until commit. All likes for that post therefore run one at a time. If the lock is held for 1–2 ms (the remaining statements plus the commit flush), the ceiling is roughly 500–1,000 likes per second on that post. Group commit does not help, because each transaction must commit before the next can even take the lock.

**Why the damage spreads.** Arrivals are 20,000/s. The surplus, about 19,000/s, waits on the row lock, and each waiter is holding a pooled connection. Every pool pointing at that cluster is exhausted within milliseconds; requests for unrelated posts on the same cluster now wait for a connection and time out. The like API fails for 1/64 of all posts because of one. (Lock-wait versus pool-wait timeouts: topic 03.)

**Storage effects.** Each update writes a new row version. At 20,000/s that is 20,000 dead versions per second for one logical row. If `like_count` is unindexed and the page has free space, these are heap-only updates and are pruned cheaply, but any long-running transaction or lagging replica with feedback enabled holds back pruning, the version chain grows, and reads of that row slow down. It also generates WAL in proportion.

**Fix.** Remove the counter from the like transaction and maintain it write-behind. The like becomes an insert of a distinct row (no shared lock), and the counter row receives one update per flush: 2 per second at a 500 ms cadence, whether the post gets 2 likes per second or 20,000.

#### K2. The unique like

**Primary key `(media_id, user_id)`.** It matches the shard key, gives uniqueness, makes "who liked" a range scan, and lets a recount be an index-only scan of one key range. `(user_id, media_id)` would scatter a post's likes across the index.

**Secondary indexes.** Each one adds a write to all 4.5 billion inserts a day. Refuse `(media_id, created_at)`: "who liked, newest first" is served by the Redis recent-likers list plus primary-key order for the long tail. Refuse an index on `user_id`: that query belongs to the read model. The table has one index.

**Concurrent duplicate inserts.** With `ON CONFLICT DO NOTHING`, the second transaction finds the first's uncommitted entry and waits for that transaction to finish. If the first commits, the second inserts nothing and reports zero rows, with no error. If the first rolls back, the second inserts. Exactly one row, exactly one change event.

**Hard delete.** Like, unlike, like becomes insert, delete, insert: +1, −1, +1, which is correct. Deletes are captured with the primary key, which contains `media_id`, so the default replica identity is enough. The cost is dead rows for vacuum. A soft delete (a `state` column) avoids index churn for habitual togglers but makes every count and every "who liked" filter on state and turns the delta rule into "state changed", which is easier to get wrong.

**If it were Cassandra.** A write is an upsert with no read: writing an existing `(media_id, user_id)` succeeds silently, and deleting a missing one does too. You cannot know whether a like was new without a lightweight transaction (`IF NOT EXISTS`), which costs several round trips of consensus and is unsuitable for 150,000 writes/s. So you cannot emit exact deltas; a double-tap may count twice. Cassandra's own counter columns are not idempotent under retry either (a timed-out increment may have applied). The counter becomes approximate by construction and periodic recounting becomes the primary mechanism rather than the safety net.

#### K3. Count drift

Mechanisms:

1. **Check-then-insert without a constraint** (J6): duplicates counted twice, removed once.
2. **Deltas emitted on intent rather than effect:** incrementing whenever the like endpoint is called, instead of only when a row was inserted; decrementing on an unlike that deleted nothing.
3. **Redelivered batches applied twice:** at-least-once consumption with a non-idempotent `+ n` and no watermark (K5).
4. **Dual writes:** like committed, event not sent, or the reverse (topic 01).
5. **Lost buffers:** in-memory or Redis-held increments lost on crash or failover (J7).
6. **Cache `INCR` on an evicted key**, later written back to the database as truth.
7. **Bulk removals that bypass the stream:** spam purges or account deletions done by partition drop, `TRUNCATE`, or with capture disabled "for speed".
8. **Capture re-snapshot:** after a connector reset, existing rows are re-read as snapshot records; counting those as +1 doubles every count on that cluster. They must be recognised and ignored, or the watermark reset deliberately.
9. **Offset resets and backfills:** rewinding the consumer group to reprocess without resetting the watermark logic to match (the watermark protects you only while offsets are comparable; a recreated topic restarts offsets at zero).
10. **The repair job itself** overwriting a counter while deltas are in flight (K4).
11. **Region failover** with asynchronous replication: like rows and counters restored to slightly different points.

**Continuous measurement.** A sampler picks random quiet posts (no change for ten minutes), compares the counter to an exact count on a replica, and publishes the fraction that disagree and the size of the disagreement, split by shard and by post age. Alert on the trend, and on the clamp-at-zero counter from section 4.2. A drift rate that is flat and tiny is noise; one that correlates with a deploy, a shard, or a connector restart points at its cause.

#### K4. Repair job

**The race.** The job runs `SELECT count(*)` and sees 1,000 rows, including a like inserted a moment ago whose delta is still in Kafka. It sets the counter to 1,000. The aggregator then applies that delta: 1,001. The repair has introduced an error. In the other direction, a delta applied between the count and the write is overwritten and lost.

**Making it safe.**

- **Repair only quiet posts:** no counter update for at least ten minutes, which is far beyond capture plus aggregation lag. With nothing in flight, counter and rows must agree.
- **Compare-and-set:** read `(like_count, version)`, count the rows, then `UPDATE media_counter SET like_count = :exact, version = version + 1 WHERE media_id = :id AND version = :seenVersion`. If any delta was applied meanwhile, zero rows change and the post is retried later. Write the corrected value to the cache through set-if-newer.
- **Pause when lagging:** if capture or aggregator lag exceeds the quiet period, the premise is false; the job stops.
- **Log every correction** with the old and new value. Corrections are the drift measurement, and a cluster of them is an incident signal.

**Which posts.** Posts that changed in the last day and have since gone quiet (the candidate list comes from the delta stream, so no index on `updated_at` is needed); a random sample of everything; and posts named by an event such as a bulk purge or a support request. Hot posts wait until they cool, which is fine: their displayed value is abbreviated and their absolute error is small relative to the count.

**Cost of a big recount.** Ten million likes is an index-only scan of ten million entries, a few hundred megabytes of index pages, taking seconds and competing for cache with live traffic, and only index-only if the visibility map is current. Run it on a replica (lag far below the quiet period), rate-limit per cluster, and schedule very large posts off-peak. Recounting everything nightly is neither affordable nor needed.

**[Staff] Money.** The repaired counter is a display value with a tolerance. It is not auditable: it has no history and can be corrected in place. Numbers that drive payouts are computed from the immutable log of like events, deduplicated on `(media_id, user_id)` with event time, aggregated in batch with a closing cut-off and late-data policy, and reconciled against the like rows. If the product also needs a real-time view, show the fast number as provisional and settle on the batch number (the same split as real-time versus batch aggregation in topic 18).

#### K5. Batched counter updates

**Crash after the database commit, before the offset commit.** The batch is redelivered and `+ n` is applied again. With plain increments the counts on every post in that batch are now too high. Per-event dedup (topic 01) would mean billions of dedup rows a day.

**Fix: store progress with the data.** Keep the highest applied offset per Kafka partition in the same database, and update it in the same transaction as the counters (section 4.2). On redelivery the records at or below the watermark are skipped. The Kafka offset commit becomes an optimisation; the database watermark is the truth.

**Across many clusters.** A transaction cannot span clusters, so a partition whose records touch several clusters would need a watermark per (partition, cluster) and several transactions per batch. The cleaner option is to align the two layouts: partition by the shard bits so each partition belongs to exactly one cluster. Then one batch is one transaction, and the watermark row lives beside the counters it protects. If shards are later moved between clusters, the partition mapping must move with them, which is a real operational constraint to state.

**The `FOR UPDATE` on the watermark** also fences a zombie: a consumer that lost its partition but is still mid-batch blocks behind the new owner, then finds the watermark at or beyond its batch and applies nothing.

**Flush interval and batch size.**

| Larger batches | Smaller batches |
|---|---|
| Fewer row updates, better collapse on hot posts, less database load | Fresher counts |
| More staleness, more to redo after a failure, more memory per batch, longer transactions | More transactions, less benefit from netting |

About 500 ms and up to 5,000 records keeps staleness near one second and a batch transaction in the low milliseconds. Under a backlog, batches fill to the record cap and efficiency improves on its own.

**Deadlocks.** With `media_id`-based partitioning, a post's deltas are in one partition, a partition has one owner, and the watermark lock serialises even a zombie against it. Two aggregators never touch the same counter rows, so they cannot deadlock. The repair job updates one row per transaction and cannot form a cycle. If you instead spread deltas across partitions by a random or salted key (K6), several aggregators update overlapping sets of rows and can deadlock unless each applies its rows in a consistent order; sorting by `media_id` is then mandatory (topic 03).

#### K6. Hot key

**Who is affected.** A hot key matters to consumers whose cost is per record. It barely matters to those whose cost is per distinct key.

- **Counter aggregator:** unaffected. Summing 10,000 deltas in memory takes microseconds, and they become one row update.
- **User-likes read model:** each record is a row insert on a different user's shard; throughput is bounded by batched inserts. Mild lag on that partition.
- **Like notifications, doing one push per like:** falls behind. One partition, one thread, 20,000 records/s each needing a remote call. Every other post whose likes share that partition waits behind the celebrity's.

Kafka itself is not the issue: 2 MB/s on a partition is nothing.

**Fixes for the per-record consumer.**

1. **Coalesce.** Nobody wants 20,000 pushes a second. Aggregate per post per window ("A, B and 9,998 others liked your photo") and rate-limit per recipient. The work becomes per key per window, and the hot key disappears. This is the right fix because it is also the right product behaviour. Cost: notification latency of one window.
2. **A hot lane.** Detect hot posts and route their records to a separate topic with its own consumers, so they cannot block the rest. Cost: detection and routing logic, and no ordering between lanes.
3. **Parallelise within the partition** by a keyed worker pool with pause/resume (topic 01, K7). Does not help when all records share one key, unless order within the key is unnecessary, which for "someone liked your post" it is.

**Using commutativity.** Because a delta is emitted only on a real row change, deltas for a post can be applied in any order and in any grouping. Ordering by `media_id` is therefore not required for correctness of the counter. You could key by `(media_id, user_id)` or salt the key to spread a hot post over many partitions, optionally with a second stage that merges partial sums. Costs: a hot post now produces one row update per partition per flush instead of one in total; several writers touch the same row (lock ordering matters, K5); the one-partition-one-cluster alignment and its single-transaction watermark are lost. Since the aggregator already neutralises the hot key, keep `media_id` partitioning and hold salting in reserve for the day a single partition's ingest rate, rather than the consumer, becomes the limit.

#### K7. Media pipeline under load

**Transcoding from a listener.** Four minutes inside the listener exceeds any sensible poll interval: the consumer is evicted, the record is redelivered to another consumer, and the transcode starts again elsewhere while the first is still running (the mechanics are topic 01, K6). Raising the poll interval to cover the longest video hides dead consumers for that long. Structure it as a hand-off: the listener's only job is a fast, idempotent insert of a `media_job` row (the primary key absorbs redelivery), then it acknowledges. Workers claim jobs with leases at their own pace. For video, the worker submits to the transcoder fleet and the job is completed by a callback or by polling, with the same fencing token.

Media that can never be processed (corrupt, unsupported, crashing the decoder) is rejected as non-retryable or quarantined by the attempt cap (J2), so it does not circulate. Dead-letter handling for malformed messages is topic 04.

**Five times peak for an hour.**

- **Priorities.** Ephemeral content that expires in 24 hours and photos (cheap, high volume, most visible) first; long videos later; backfills paused entirely. `priority` on the job row and separate fleets per class enforce it.
- **Degrade the work, not the upload.** Publish with the minimum rendition set and generate the rest afterwards as a low-priority job. Optional stages (alt-text) are skipped and backfilled.
- **Scale on the right signal:** age of the oldest pending job per class, not CPU. Pre-scale for known events; cold workers and lag-driven autoscaling are covered in topic 07.
- **Client experience.** Uploads go straight to object storage, which absorbs the burst; the client sees "processing" for longer. If the backlog age passes a threshold, the create call returns 429 with `Retry-After` for the lowest-priority class, and the app keeps the upload queued locally. Never accept work and then drop it.

**[Staff] Backfilling a billion items.**

- **Separate lane:** `job_class = 'BACKFILL'`, lowest priority, its own worker fleet with a hard concurrency cap, on spare or off-peak capacity. Live classes never wait behind it because fleets and claim queries are separate.
- **Feedback throttle:** the backfill watches live publish latency and object-store or database error rates and slows itself or stops when they degrade.
- **Restartable by construction:** the unit of work is one `(media_id, stage)` checkpoint with a deterministic output key, so stopping and resuming at any point repeats at most the in-flight items. Enumerate by `media_id` range per shard with a persisted cursor, rather than materialising a billion job rows up front.
- **Order by value:** most-viewed media first; the long tail may be better served by generating the new format on first request.
- **Arithmetic:** at 2,000 items/s the backfill takes 1,000,000,000 / 2,000 = 500,000 s, about six days. Decide the rate from the storage and compute budget, not from what the workers can do flat out.
- **Rollout safety:** canary on 0.1%, verify output quality and size, and only switch clients to the new format once coverage for the media they request is high, with fallback to the old rendition.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| One viral post takes down likes on a whole cluster | Counter row updated inside the like transaction; all likes queue on one row lock and hold pooled connections | Write-behind counter; like is a single-row insert only |
| Count off by one after a double-tap, forever | Check-then-insert with no unique constraint | Primary key `(media_id, user_id)`, `ON CONFLICT DO NOTHING`, delta only on a real row change |
| 500 on a duplicate like; "transaction is aborted" | Unique violation inside a transaction on PostgreSQL | Avoid the error with `ON CONFLICT`; do not catch-and-continue |
| Like flips back after a retry | Toggle endpoint is not idempotent | `PUT` / `DELETE` on the like resource |
| Counts too high after a consumer restart | Batched increments redelivered | Offset watermark updated in the same transaction as the counters |
| Post with millions of likes shows "1" | `INCR` on an evicted cache key | Cache absolute value plus version, set-if-newer |
| Counts doubled on one cluster after a connector reset | Snapshot records counted as new likes | Ignore snapshot records; treat re-snapshot as a controlled procedure |
| Repair job makes active posts wrong | Recount races with in-flight deltas | Repair quiet posts only, compare-and-set on version |
| Other posts' like notifications delayed behind a celebrity's | Per-record work on a hot key | Coalesce per post per window; hot lane if needed |
| Pool stuck at core size, photos wait minutes, OOM | Unbounded executor queue, mixed workloads, tasks holding bytes | Separate bounded executors, pull-based claiming, pass ids not bytes |
| Fleet restarts in a loop on one upload | Decompression bomb plus at-least-once redelivery | Validate dimensions before decoding; attempt counter incremented at claim; quarantine |
| Duplicate pushes, inflated post count, orphaned objects | Whole-method retry over non-idempotent steps; retries multiplied across layers | Deterministic keys, upserts, conditional publish with one event, one retry layer |
| Same video published by two workers | Lease expired during a pause; no fencing | Attempt number as fencing token on every commit |
