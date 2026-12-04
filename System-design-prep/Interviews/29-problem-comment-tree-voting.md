# 29 — Problem: Comment Trees and Vote Scoring (Reddit)

**Self-test sheet. No answers here.** Reference guide: `29-solution-comment-tree-voting.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** tree storage and query cost (adjacency list, materialised path, closure table); per-request tree assembly (N+1, recursion depth, allocation); hot-thread read stampede under continuous invalidation; vote pipeline batching, flips, and score lag.
**Patterns under test:** Composite, Cache-Aside (and where refresh-ahead replaces it), request collapsing.
**Owned elsewhere, cross-reference only:** outbox and idempotent consumers (01), hot-row locking (03), cache stampede basics (06), leases (16), counter drift and repair (21).

---

## 1. Business and scale context

### Problem statement

You own **comments and comment voting** for a discussion platform. A post has a tree of comments of arbitrary depth. Users read a thread sorted by *best*, *top*, *new*, or *controversial*; the page shows a bounded window of the tree (roughly the 200 most relevant comments) with "load more replies" stubs for the rest. Users vote each comment up or down, can change or retract the vote, and expect their own vote and their own new comment to appear immediately.

Most threads are tiny. A few are enormous: a live-event megathread collects 100,000+ comments in a few hours while tens of thousands of people per second reload it.

### Scale

| Metric | Value |
|---|---|
| Daily active users | 100 million |
| Thread page views | 1 billion/day (average 11,600/s, peak 50,000/s) |
| New comments | 8 million/day (average 93/s, peak 600/s) |
| Comment votes | 80 million/day (average 930/s, peak 6,000/s) |
| Thread size | median 15 comments, p99 2,000, largest 100,000+ |
| One megathread at peak | 30,000 views/s, 100 new comments/s, 2,000 votes/s |
| Comment row | about 0.7 KB (body about 500 bytes) |
| Comment storage, 5 years | 8M x 365 x 5 = 14.6 billion rows x 0.7 KB = about 10 TB before replication |
| Vote storage, 5 years | 80M x 365 x 5 = 146 billion rows x about 60 bytes = about 9 TB before replication |

### Functional requirements

1. Create, edit, and delete comments; a reply references its parent. Deleting a comment with replies leaves a placeholder.
2. Read a thread as a windowed tree under a chosen sort; expand any subtree ("load more replies", "continue this thread").
3. Vote up, down, or retract on a comment. One user, one vote per comment, changeable at any time.
4. Scores drive ranking. *Best* uses a confidence-based score from ups and downs, not the raw difference.
5. The reader sees which comments they have voted on.

### Non-functional requirements

1. Thread page p99 under 200 ms, including megathreads.
2. Vote acknowledgement p99 under 100 ms.
3. Score freshness: a vote is reflected in displayed scores and ranking within 5 seconds normally, within 60 seconds when degraded.
4. Read-your-writes for the user's own vote and own comment.
5. A user's vote is never counted twice and never lost. Displayed totals may lag; they may not drift permanently.
6. One megathread must not degrade every other thread.

---

## 2. Architecture and scale pressure tests

**A1. Tree storage model.** Compare adjacency list (`parent_id`), materialised path, closure table, and nested sets for this workload. For each: cost of inserting a reply, cost of reading a whole thread, cost of reading one subtree, storage overhead with the numbers above. Choose one and say what you add to it.

**A2. Sharding.** Pick shard keys for comments and for votes. With your choice, how do you serve (a) a whole thread, (b) "which comments in this thread have I voted on", (c) "all comments by this user", and (d) the vote totals for a comment, without scatter-gather on the hot paths?

**A3. The megathread.** 100,000 comments, 30,000 views/s. Work out with arithmetic why each of these fails: loading the thread from the database per request; loading it from a cache per request; fetching 200 comment bodies from a cache per request. Then say what you cache, at what granularity, and where it lives.

**A4. Bottlenecks and single points of failure.** Walk the read path and the vote path. Which components are stateful, what happens when each is lost or restarted, and how does a derived in-memory tree catch up with the database without missing or double-applying changes?

**A5. Consistency.** Which data needs read-your-writes and which may lag? Describe at least three anomalies a user can see when the tree view is derived asynchronously (think: own reply, reply to a comment the view has not seen yet, score versus arrow state) and how each is handled.

**A6. Sorting.** Where is each sort order computed: in SQL, at tree-build time, or per request? Why is an index on score a bad idea here? What does *best* need that *top* does not, and what does that imply for what you store per comment?

**A7. [Staff] Migration.** The legacy system stores each thread's tree as one serialized blob (parent map plus pre-sorted child lists) in a key-value store. Every new comment does read-modify-write of the blob under a distributed lock. On megathreads the lock times out, comments go missing from the tree, and the blob is several megabytes. Plan the move to your design with no downtime, including the first mitigation you would ship this week.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. N+1 tree assembly.** Production code:

```java
@Transactional(readOnly = true)
public CommentNode load(long commentId) {
    Comment c = commentRepo.findById(commentId).orElseThrow();
    List<CommentNode> children = commentRepo.findByParentIdOrderByScoreDesc(commentId).stream()
            .map(child -> load(child.getId()))
            .toList();
    return new CommentNode(c, children);
}

public List<CommentNode> thread(long postId) {
    return commentRepo.findByPostIdAndParentIdIsNull(postId).stream()
            .map(c -> load(c.getId()))
            .toList();
}
```

- How many queries does `thread()` issue for a 5,000-comment thread? What is the latency at 0.5 ms per query?
- `thread()` is not transactional and calls `load()` on `this`. What does that mean for the `readOnly` transaction and for connection usage? (Mechanism is topic 01; state the consequence here.)
- Rewrite the access pattern. How many queries should a whole thread take, and what does the in-memory assembly look like?

**J2. Recursion depth.** A bot creates a reply chain 12,000 comments deep. The thread endpoint starts returning 500s with `StackOverflowError`; after you fix the assembly, serialization of the nested response fails instead.
- Explain both failures.
- Give the structural fix for traversal and for the response shape.
- Why is "increase `-Xss`" a poor answer, and what changes with virtual threads?

**J3. Allocation.** A teammate caches the megathread's comment rows in Redis and builds a `Map<Long, CommentNode>` plus child lists on every request "because it's just CPU".
- Estimate bytes allocated per request for a 100,000-node object graph, and the allocation rate at even 100 requests/s.
- What does that do to the garbage collector, and why do these graphs get promoted?
- Redesign the in-memory representation so that readers allocate almost nothing. What is the memory per 100,000-comment thread?

**J4. Request collapsing.** When a hot thread's cached window expires, 400 concurrent requests on one pod all rebuild it.
- Implement in-process single-flight with `ConcurrentHashMap` and `CompletableFuture`. Why should the loader not run inside `computeIfAbsent`?
- What happens to the 399 waiters when the one load fails or is slow? When a caller cancels or times out?
- How is this different from `@Cacheable(sync = true)`, and what does neither of them solve across 200 pods?

**J5. Pattern selection.**
- Where does Composite fit in this system and where does it actively hurt?
- How do you model a "load more replies" stub and a deleted-with-children placeholder?
- Cache-Aside is the default caching pattern. Why does it fail for a megathread's tree, and what replaces it?

**J6. Concurrent readers and a mutating tree.** The in-memory tree for a hot thread receives 100 new comments and 2,000 score changes per second while thousands of requests traverse it.
- Compare a read-write lock, a fully immutable snapshot swapped by reference, and in-place score updates with structural copy-on-write.
- What are the visibility guarantees a reader needs, and how do you get them?
- What is the garbage cost of rebuilding a snapshot every 2 seconds, and how do you bound it?

**J7. [Staff] Sizing and cold start.** Size the tier that holds trees in memory: how many threads fit per pod, what the eviction policy weighs, and how requests find the pod that holds a thread. Then: a deploy restarts every pod in 10 minutes during a megathread. What breaks, and what do you build so it does not?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Recursive CTE.** "Continue this thread" loads one subtree from the database.
- Write the recursive query for a subtree bounded by depth and row count.
- Which index does it need? What happens without it?
- List the pitfalls: termination, cycles, planner estimates, shard routing, and the engine-specific recursion limit.
- When is a recursive query the wrong tool even though it works?

**K2. Path and closure trade-offs, concretely.**
- Materialised path: how do you index it for prefix queries, and what breaks at depth 1,000?
- Closure table: how many rows for 14.6 billion comments, and what does one insert at depth 1,000 cost?
- Why does a path-ordered index not give you the page you need?

**K3. Casting a vote.** Design the vote write.
- Schema and key so that one user has one vote per comment and "my votes in this thread" is one range read.
- A user double-taps upvote; two requests arrive 3 ms apart. Then they switch from up to down. Show the SQL and what each transaction sees.
- Why should the API accept the target state (`direction: 1 | 0 | -1`) rather than an action ("upvote")?

**K4. The naive counter.** The first implementation runs `UPDATE comment SET score = score + 1 WHERE comment_id = ?` in the vote request, and `comment` has an index on `(post_id, score)` for sorting.
- The top comment of a megathread takes 300 votes/s. What happens to latency, to the connection pool, and to the table and its indexes over an hour? (Lock-queue mechanics are topic 03; counters in general are topic 21. Explain what is specific here.)
- What do you separate, and what do you stop indexing?

**K5. Vote events: shape, key, order.**
- Should the event carry a delta (`up +1`) or the new state (`user 7 now votes -1`)? What does each need from the consumer?
- A user flips up to down to up within a second. Does event order matter in your design?
- Choose the partition key among `user_id`, `comment_id`, and `post_id`. What does the megathread do to each choice?

**K6. The batching aggregator.** The first aggregator processed one event per transaction (`UPDATE comment_score ... ; INSERT INTO processed_event ...`) at about 3 ms each. During a megathread, lag on one partition grew by a million events in ten minutes.
- Show the arithmetic.
- Redesign it to apply a whole poll as one statement. How do you keep it effectively-once without a per-event dedup row? How is a zombie consumer fenced after a rebalance?
- Which consumer settings shape the batch, and what is the trade-off against freshness?
- Under what partitioning would two aggregator instances deadlock each other, and why does yours not?

**K7. Score lag and moving sort orders.** The aggregator's database shard fails over; for six minutes no scores move, then the backlog drains.
- What does the user see during the six minutes, and what must still be correct?
- Why does this design catch up faster the further behind it is?
- A reader opens a thread, scrolls for a minute, and taps "load more replies". Scores have changed. How do you avoid duplicated or skipped comments?
- What do you alert on?

**K8. [Staff] Duplicates and drift.** Deltas are not idempotent. The change-data-capture connector restarts and republishes ten seconds of vote events with new Kafka offsets.
- Why does the offset-in-database technique from K6 not protect you?
- Give two defences with different costs.
- Votes are sharded by user; scores live with the comment. How do you verify that totals match the votes without a cross-shard scan in the request path, and how do you apply a correction without racing live votes?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Recursive query or recursive JPA load per request; `score = score + 1` in the request path with an index on score; "cache the thread in Redis" with no size or invalidation arithmetic |
| Senior | Chooses adjacency list with `post_id` and one-query load; iterative traversal and flat response; separates vote, score, and comment rows; batching aggregator with correct idempotency; single-flight with correct failure handling |
| Staff | Two-level design (shared structural snapshot plus cached rendered windows) justified by allocation and invalidation arithmetic; time-based refresh instead of event invalidation for hot threads; stream/snapshot catch-up without gaps; delta-versus-state reasoning carried through to dedup and reconciliation; a migration plan with a shadow-compare phase |
