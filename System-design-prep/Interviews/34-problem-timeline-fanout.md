# 34 — Problem: Home Timeline Fan-out (Twitter)

**Self-test sheet. No answers here.** Reference guide: `34-solution-timeline-fanout.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** celebrity fan-out (hot keys and unbounded work per event), fan-out worker pool sizing and backpressure, Redis timeline memory and eviction, cache rebuild for returning inactive users.
**Patterns under test:** hybrid push/pull, Strategy (fan-out policy), priority lanes.

---

## 1. Business and scale context

### Problem statement

You own the **Home Timeline** system. When someone posts a tweet, their followers should see it in their home timeline within seconds. When someone opens the app, their timeline must load fast.

Two other teams own neighbouring systems: the **Tweet Service** (stores tweets, publishes `tweet.created` and `tweet.deleted`) and the **Social Graph Service** (who follows whom; see topic 16 for its internals). Yours consumes tweet events, maintains a per-user timeline cache, and serves `GET /timeline/home`.

Three ways to build it:

```
Push (fan-out on write):  tweet -> insert tweet id into every follower's cached timeline
Pull (fan-out on read):   read  -> fetch recent tweets of everyone I follow, merge
Hybrid:                   push for most authors, pull for a few
```

### Scale

| Metric | Value |
|---|---|
| Daily active users | 250 million |
| Users active in the last 30 days (timeline cached) | 300 million |
| Tweets per day | 400 million (average 4,630/s, peak 12,000/s) |
| Home timeline reads | 250M x 15 per day = 3.75 billion (average 43,000/s, peak 200,000/s) |
| Average accounts followed per user | 300 (hard cap 5,000) |
| Average **registered** followers per tweet, excluding accounts above 1M followers | 250 |
| Average **active** followers per tweet, same exclusion | 100 |
| Accounts with more than 1 million followers | about 10,000; they post about 500,000 tweets/day; average 5 million followers; the largest has 100 million |
| Timeline cache depth | 800 most recent entries per user |
| Tweet row (text and metadata) | about 300 bytes |
| Tweet storage, 5 years | 400M x 300 B x 365 x 5 = about 219 TB before replication |

### Functional requirements

1. A tweet appears in followers' home timelines, newest first (ranking is out of scope until A7).
2. An author always sees their own tweet immediately after posting.
3. Deleted tweets, and tweets from blocked or muted authors, never appear.
4. Timeline pagination is stable while new tweets arrive.
5. A user returning after months of inactivity gets a correct timeline.

### Non-functional requirements

1. Timeline read latency p99 under 200 ms.
2. Time from tweet to follower timeline: p99 under 5 seconds for ordinary authors, under 60 seconds for large accounts.
3. Read availability 99.99%. A stale timeline is acceptable; an error page is not.
4. A single tweet by anyone must not be able to delay everyone else's tweets.
5. Timeline cache is a cache: losing it must be survivable without losing data.

---

## 2. Architecture and scale pressure tests

**A1. Push, pull, or hybrid.** Using the scale table, compute the steady-state cost of pure pull (lookups per second at read peak) and pure push (timeline inserts per second, with and without the accounts above 1M followers). What do the numbers tell you?

**A2. Where is the threshold?** You choose hybrid. On what basis does an author go from push to pull: follower count, active follower count, tweet rate, something else? Give a cost model, not a magic number. What does the read path pay for every author moved to pull?

**A3. Fan out to whom?** Only 40% of registered followers were active in the last 30 days. How much write load does skipping inactive users save, where is "active" recorded, and what do you owe those users when they come back?

**A4. Single points of failure.** For each of: the fan-out pipeline, the timeline cache, the social graph service, the tweet store — what does the user see when it is down or slow, and what is your degraded mode?

**A5. Consistency.** Which guarantees are strict and which are eventual? Specifically: read-your-own-tweet, delivery delay to followers, deleted tweets, and a block applied one second ago.

**A6. Sharding the timeline cache.** 300 million timelines do not fit on one node. How do you partition, how does a fan-out batch for 1,000 followers interact with the partitioning, and what replication factor do you pay for given that it is "only a cache"?

**A7. [Staff] Ranked timelines and multiple regions.** (a) Product replaces reverse-chronological order with a ranked timeline. What role does the fan-out cache play now, and what changes? (b) You run in three regions. Where does fan-out happen, and what happens to the surviving regions when one fails and its users arrive with no cached timelines?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The naive fan-out worker.** Production code:

```java
@KafkaListener(topics = "tweet.created", groupId = "fanout")
public void onTweet(TweetCreated e) {
    List<Long> followers = graphClient.allFollowers(e.authorId());          // one call, full list
    followers.parallelStream().forEach(f ->
        redis.opsForZSet().add("tl:" + f, String.valueOf(e.tweetId()), e.tweetId()));
}
```

Pods have 8 cores and a 4 GB heap. It works in staging. In production an account with 2 million followers tweets, and within minutes the consumer group is rebalancing continuously and two pods are OOM-killed.
- Walk the causal chain with numbers (assume 0.5 ms per Redis round trip).
- Identify every separate defect in these four lines. There are at least five.
- What is wrong with using the tweet id as the sorted-set score?

**J2. Sizing the worker pool.** After the rewrite, a fan-out task covers 1,000 followers and takes about 15 ms as one pipelined batch. Peak load is 1.2 million deliveries per second.
- How many concurrent workers do you need? Show the formula.
- Redis latency degrades tenfold. What happens to required concurrency, and why is "add more threads" the wrong reaction?
- The first rewrite used `Executors.newFixedThreadPool(64)`. What is the hidden problem, and what do you use instead?
- Would virtual threads change the answer?

**J3. The Redis client as an unbounded queue.** The service uses Lettuce asynchronously. A Redis shard stalls for 40 seconds during a failover. Heap usage on every fan-out pod climbs to the limit, then pods are OOM-killed — after which Redis is healthy again but the pods are not.
- Where was the memory?
- Which client settings bound it, and what should the application do when the bound is hit?
- What is the right command timeout for a fan-out write, and what is the client's default?

**J4. In-JVM caches on the read path.** To cut Redis and tweet-store calls, the read service caches hydrated tweets and the recent tweets of very large accounts in the JVM. The cache was configured with a maximum entry count. Over weeks, old-generation occupancy creeps up and pauses lengthen.
- Why is a count-based bound wrong here?
- How do you size and bound it properly, and what belongs in this cache versus in Redis?
- What does a cache of millions of long-lived objects do to the collector, and what are your options?

**J5. Strategy for fan-out policy.** Design the policy abstraction: ordinary authors are pushed, mid-size accounts are pushed in rate-limited chunks to active followers only, very large accounts are not pushed at all.
- Show the interface and the selector.
- An author crosses the pull threshold in either direction while their recent tweets are still within followers' 800-entry windows. What breaks in each direction, and how do you make the transition safe?

**J6. Read-path merge under a deadline.** A timeline read must merge the cached (pushed) entries with recent tweets from the large accounts the user follows, then hydrate and filter, all within 200 ms.
- How do you run the lookups concurrently with a hard deadline?
- What is returned when the large-account lookup is slow? When hydration is slow? When the user's timeline key is missing?
- [Staff] One very large account's recent-tweets key is read by a large share of all timeline requests. What does that do to the cache tier, and how do you remove the hot spot?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Redis data structure and memory.** Compare a Redis list and a sorted set for the timeline.
- Operations needed: insert, trim to 800, page read, dedup, out-of-order insert. Which structure supports which?
- Estimate memory for 300 million timelines of 800 entries under compact and non-compact encodings. What decides which encoding Redis uses?
- What do you store as score and member, and why?

**K2. Eviction.** Memory is finite, so the cluster runs with `maxmemory` and an eviction policy.
- With an LRU policy, which timelines get evicted in a push system? (Think about what counts as a "use".)
- A timeline is evicted. The next fan-out write for that user arrives. What does the user see on their next read if you do nothing special?
- Design the write and the expiry so that (a) inactive users are the ones evicted and (b) a partial timeline is never mistaken for a complete one.
- How do you distinguish "evicted" from "this user's timeline is legitimately empty"?

**K3. Rebuild for returning users.** A user returns after 90 days; their timeline key is gone.
- Describe the rebuild and its cost in lookups.
- A tweet from someone they follow is being fanned out while the rebuild runs. Show the interleaving that loses it, and fix it.
- A global event brings 5 million lapsed users back within 10 minutes. Compute the extra load. What do you serve while rebuilds queue, and how do you stop two requests from the same user rebuilding twice?

**K4. The celebrity tweet.** The 100-million-follower account tweets, and then replies to itself six times.
- If it were pushed, how long would it occupy the entire fan-out fleet at peak capacity?
- It is one Kafka record. What happens to the consumer that receives it?
- Under hybrid, where has the hot spot moved to, and is that better?

**K5. Fan-out lag and priority lanes.** A burst of tweets from accounts with 200,000–900,000 followers (a breaking news story) pushes fan-out lag to minutes. Ordinary users notice their friends' tweets arriving late.
- Why can Kafka not prioritise within a topic, and what is the lane design?
- Lanes have separate topics and consumer groups, yet the fast lane still slows down during the burst. Why?
- What do you measure and alert on? What do you shed first?

**K6. Splitting large fan-outs.** How does one `tweet.created` for an author with 800,000 followers become bounded units of work?
- What is in a task record, and what is its key?
- A task fails halfway through its 1,000 followers and is retried. Is that safe? Why?
- The original pipeline keyed everything by `author_id` "to preserve ordering". What did that cost, and was the ordering needed?

**K7. Deletes, unfollows, and blocks.** A tweet is deleted two seconds after posting, while its fan-out is still in progress.
- Show how a "remove from timelines" fan-out can lose the race.
- What is the correct place to enforce deletion, blocks, and mutes, and what does it cost?
- A user unfollows an account. What happens to that account's entries already in their timeline?

**K8. [Staff] Cache-tier failure.** Redis replication is asynchronous. A primary fails; the promoted replica is missing the last second of writes. Later, an entire availability zone's worth of timeline shards is lost.
- For the single failover: what is wrong with the affected timelines, can you tell which ones, and does it matter?
- For the zone loss: 10% of timelines are gone at once. What is the read-path behaviour in the first minute, and how do you keep the rebuild from taking down the tiers it reads from?
- What would you have decided in advance about replication and capacity so that this is routine?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Picks push or pull without arithmetic; "use a queue" for celebrities; loads all followers into memory; relies on LRU without asking what touches a key |
| Senior | Hybrid with numbers; chunked, idempotent, pipelined fan-out with a bounded pool; sorted set with trim; exists-guarded writes; lanes for large accounts; filters deletes at read time |
| Staff | All of the above plus: threshold as a cost model with hysteresis, shared-downstream contention between lanes, sorted-set score precision and encoding thresholds, rebuild races and stampede control, region and zone failure as capacity planning, ranked timeline implications |
