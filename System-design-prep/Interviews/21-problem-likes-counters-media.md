# 21 — Problem: Likes, Counters and Media Processing (Instagram)

**Self-test sheet. No answers here.** Reference guide: `21-solution-likes-counters-media.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** counter hot rows and write-behind batching, denormalised count drift and repair, Kafka hot keys from celebrity posts, media-pipeline executor sizing and retries of non-idempotent steps.
**Patterns under test:** Write-Behind, Pipeline.
**Owned elsewhere (cross-referenced only):** outbox and rebalance storms (01), idempotency keys and unknown outcomes (02), lock ordering and pool-versus-lock timeouts (03), thread pool starvation and poison pills (04), cache stampede and bulkheads (06), queue-table contention (07), off-heap diagnosis (08).

---

## 1. Business and scale context

### Problem statement

You own two services behind every post on a photo and video sharing app:

- **Engagement Service**: records likes and unlikes, answers "has this viewer liked this post?", and serves the like count shown under every post.
- **Media Service**: accepts an uploaded photo or video, runs it through a processing pipeline (validation, moderation scan, renditions, thumbnails), and publishes it.

The feed, notifications, ranking and creator insights all consume what these two produce. A like must never be recorded twice for the same user and post. The displayed count may be slightly stale but must not drift away from the truth over time.

### Scale

| Metric | Value |
|---|---|
| Daily active users | 500 million |
| Likes per day | 4.5 billion (average 52,000/s, peak 150,000/s) |
| Unlikes | about 5% of likes |
| Like-count reads | 500M users x 100 posts viewed = 50 billion/day (average 580,000/s, peak 1.5 million/s) |
| Celebrity post | account with 600M followers; 10 million likes in the first hour; peak 20,000 likes/s on **one** post |
| Uploads per day | 100 million (average 1,160/s, peak 3,500/s); 80% photo, 20% video |
| Average original size | photo 2 MB, video 25 MB |
| Like row (heap + primary-key index) | about 100 bytes |
| Like storage, 5 years | 4.5B x 100 B x 365 x 5 = about 820 TB before replication |
| Original media, per day | 80M x 2 MB + 20M x 25 MB = 160 TB + 500 TB = 660 TB |
| Original media, 5 years | 660 TB x 365 x 5 = about 1.2 EB before renditions and replication |

### Functional requirements

1. Like and unlike a post. A user can like a post at most once.
2. Show each post's like count and whether the viewer has liked it.
3. List who liked a post (paginated).
4. Upload a photo or video; process it; publish exactly once.
5. Followers are notified of a new post once. The owner is notified of likes in a sensible, coalesced way.

### Non-functional requirements

1. Like/unlike latency p99 under 100 ms; availability 99.99%.
2. Count read latency p99 under 20 ms.
3. Displayed count is at most 5 seconds stale at p99, and long-term drift from the true count stays under 0.01%.
4. A viewer always sees their own like reflected immediately.
5. Photo published within 5 seconds p95 of upload completion; video within 60 seconds p95.
6. One celebrity post must not degrade likes on any other post.

---

## 2. Architecture and scale pressure tests

**A1. Sharding the like store.** Compare sharding like rows by `media_id` and by `user_id`. For your choice, how do you serve all three of: "has this viewer liked these 50 feed posts?", "who liked this post?", and "posts this user has liked"?

**A2. Where does the count live?** Compare (a) `count(*)` on read, (b) a counter row updated synchronously in the like transaction, (c) a counter updated asynchronously. For each of the three audiences — the viewer who just tapped like, everyone else looking at the count, and creator insights or anything money-related — state the consistency you promise and where the number comes from.

**A3. The celebrity post.** 20,000 likes per second land on one post for ten minutes. Walk through every component the like passes through and say what happens at each: the like-row insert, change capture, the Kafka partition, the counter update, the count cache, and like notifications. Which components are fine, which are at risk, and what is your "hot media" mitigation?

**A4. Count read path.** 1.5 million count reads per second, p99 under 20 ms. Design the cache. What exactly is written to it, by whom, and why is `INCR` on the cached count a trap? What does a reader see after a cache node is replaced?

**A5. Single points of failure.** For each of these, state what users see when it fails and what you built so it is not an outage: the change-capture connector, the counter aggregator, the count cache, the moderation dependency in the media pipeline, and object storage.

**A6. Storage growth.** 820 TB of like rows and over an exabyte of originals in five years. What do you tier, what must stay in the online store, and would you still choose the same database for like rows at this size?

**A7. [Staff] Migrating the counter.** Today the counter is updated synchronously inside the like transaction (option b in A2). You must move to asynchronous write-behind with no downtime and no visible jump in any count. Give the phases, how you verify, and how you roll back.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. One executor for everything.** The media worker uses a single pool:

```java
@Bean
public ThreadPoolTaskExecutor mediaExecutor() {
    var ex = new ThreadPoolTaskExecutor();
    ex.setCorePoolSize(8);
    ex.setMaxPoolSize(64);
    return ex;
}

public void onUpload(MediaUploaded e, byte[] original) {
    mediaExecutor.execute(() -> process(e, original));   // photos about 200 ms, videos about 30 s
}
```

During a normal evening, photo publish latency jumps from 2 seconds to several minutes, the pool never grows beyond 8 threads, and pods die with `OutOfMemoryError`.
- Explain all three symptoms from the configuration and the code.
- Give the sizing rule for CPU-bound and for I/O-bound stages, with a worked number for each.
- Redesign the executors. Where does backpressure come from in your design?

**J2. One image kills a pod.** A 3 MB JPEG upload causes a worker to die. The pod restarts, another worker picks up the same job and dies too. Over twenty minutes the whole fleet restarts in a loop.
- Why can a 3 MB file need gigabytes of memory?
- How do you bound memory per image and across concurrent images?
- Why does the failure spread across pods, and what one mechanism stops it?

**J3. Retried side effects.** The publish step:

```java
@Retryable(maxAttempts = 5, backoff = @Backoff(delay = 200))
public void finishUpload(long mediaId, long ownerId) {
    byte[] original = storage.get(originalKey(mediaId));
    String key = "renditions/" + UUID.randomUUID() + ".jpg";
    storage.put(key, resizer.resize(original, 1080));
    renditionRepo.save(new Rendition(mediaId, "1080", key));
    profileRepo.incrementPostCount(ownerId);
    notifier.notifyFollowers(mediaId);          // HTTP, 2 s timeout
}
```

Support reports profiles whose post count is too high, followers receiving the same "new post" push three times, and a storage bill growing faster than uploads.
- Trace exactly how one slow `notifyFollowers` call produces all three.
- This method is invoked from a Kafka listener and `notifier` has its own HTTP retries. How many notification attempts can one upload generate in the worst case?
- Rewrite the step so that retrying it any number of times is harmless.

**J4. Two workers, one video.** A video transcode takes four minutes. Occasionally two workers process the same video at the same time and both "publish" it.
- Give three ways this happens with at-least-once job delivery.
- Design the claim so that at most one worker's result is committed. Why is a lease on its own insufficient?
- What should a worker do on SIGTERM during a deploy?

**J5. Pattern selection.** The processing code is one 600-line method. Product wants to add automatic alt-text generation and a new video codec, and wants a failed alt-text step not to block publishing.
- Design it with the Pipeline pattern: the stage interface, how progress is checkpointed, how optional stages are handled.
- How is Pipeline different from Chain of Responsibility here?
- Where does a stage's output go so that a restarted pipeline can resume rather than restart?

**J6. The like endpoint.** The original code:

```java
@Transactional
public void like(long mediaId, long userId) {
    if (!likeRepo.existsByMediaIdAndUserId(mediaId, userId)) {
        likeRepo.save(new Like(mediaId, userId));
        counterRepo.increment(mediaId);
    }
}
```

- A double-tap sends two requests 30 ms apart. What happens without a unique constraint? With one?
- Why is "catch the duplicate-key exception and carry on" not a fix on PostgreSQL inside this transaction?
- Why is a `POST /like/toggle` endpoint a design error for mobile clients?
- A user taps like, unlike, like in one second on a flaky connection. What can go wrong, and where do you fix it?

**J7. [Staff] The in-memory buffer.** A teammate proposes a simpler write-behind: buffer increments in the service and flush once a second.

```java
private final ConcurrentHashMap<Long, LongAdder> pending = new ConcurrentHashMap<>();

public void recordLike(long mediaId) {
    pending.computeIfAbsent(mediaId, k -> new LongAdder()).increment();
}

@Scheduled(fixedDelay = 1000)
void flush() {
    for (var e : pending.entrySet()) {
        counterRepo.add(e.getKey(), e.getValue().sum());
        pending.remove(e.getKey());
    }
}
```

- Find the race that loses increments even when nothing crashes, and fix it.
- List what else is lost or double-counted (crashes, deploys, database errors).
- Under what conditions is this design acceptable, and what does a log-based buffer give you that this cannot?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The hot counter row.** With the J6 code, the celebrity post brings the like API down for every post on the same database cluster.
- Explain with numbers why one row limits throughput, and why the damage is not confined to that post.
- What does 20,000 updates per second to one row do to PostgreSQL storage, separately from locking?
- Give the fix and the new write rate on that row.

**K2. The unique like.** Design the like table.
- Primary key column order and why. Which secondary indexes do you add, and which do you refuse?
- What does `INSERT ... ON CONFLICT DO NOTHING` do when two transactions insert the same key concurrently?
- Hard delete or soft delete for unlike?
- If the like store were Cassandra instead, what could you no longer know at write time, and what does that do to the counter?

**K3. Count drift.** After six months, an audit finds 0.4% of posts with a displayed count that differs from the number of like rows. List at least six distinct mechanisms that create drift in a denormalised counter. How do you measure drift continuously rather than by audit?

**K4. Repair job.** Design the job that corrects drifted counters.
- A naive "set counter = count(*)" makes things worse on active posts. Explain the race.
- Make it safe, and say which posts you repair and when.
- What does recounting a post with 10 million likes cost?
- [Staff] Creator payouts will depend on engagement numbers. Does the repaired counter qualify? If not, what does?

**K5. Batched counter updates.** The aggregator consumes like deltas from Kafka, sums them per post in memory, and applies one `like_count = like_count + n` per post per batch.
- The batch commits to the database, then the consumer crashes before committing offsets. What happens to the counts? Design the fix so it works when counters are spread over many database clusters.
- What sets the flush interval and batch size, and what do you trade?
- Can two aggregator instances deadlock each other? Under which keying scheme?

**K6. Hot key.** Deltas are keyed by `media_id`. The celebrity post puts 20,000 extra messages per second on one partition.
- Which consumers of that topic are unaffected and which fall behind? Why?
- For the consumer that falls behind, give three fixes and their costs.
- Counter deltas are commutative. What does that let you change about partitioning, and what does it cost you?

**K7. Media pipeline under load.**
- A four-minute transcode is started from a Kafka listener. What goes wrong and how do you structure the hand-off instead?
- On New Year's Eve uploads run at five times peak for an hour. What is prioritised, what is delayed, and how do clients experience backpressure?
- [Staff] A new rendition format must be generated for one billion existing media items. How do you run the backfill without starving live uploads, and how do you make it restartable?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Increments a counter row in the like transaction and scales the database; "use Redis INCR" with no account of loss or retries; one thread pool for all media work; retries whole methods |
| Senior | Unique constraint plus `ON CONFLICT`; asynchronous aggregated counter with an idempotent batch apply; names real drift sources and a safe repair; separate, bounded executors; every pipeline step idempotent with deterministic outputs |
| Staff | All of the above plus: per-audience consistency contract, hot-media mode for the insert path, watermark-in-database effectively-once apply across shards, fencing for long jobs, zero-downtime counter migration with verification, exact numbers for money derived from the log rather than the counter |
