# 29 — Solution: Comment Trees and Vote Scoring (Reddit)

Staff-level reference guide for `29-problem-comment-tree-voting.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Comments are stored as an adjacency list with `post_id` on every row and sharded by `post_id`, so a whole thread is one range scan on one shard and nothing recursive runs in the request path. The tree is never assembled per request. A small stateful **tree tier** holds, per active thread, an immutable struct-of-arrays snapshot (ids, parent index, ups, downs, per-sort child order) that all readers share; a request walks it iteratively with a node budget and gets about 200 ids. The stateless read tier hydrates bodies and caches the **rendered window** per (post, sort) for a second or two, refreshed by time, not by invalidation. Votes are one row per (user, comment) sharded by user; the vote transaction computes a **delta** against the locked old vote and writes it to an outbox. A batching aggregator coalesces deltas per comment and applies a whole poll as one statement, committing its Kafka offset in the same database transaction. Scores lag by a second or two; a user's own vote and own comment are overlaid immediately.

Cross-references: outbox and CDC mechanics, idempotent consumers (topic 01); hot-row lock queues and pool sizing (03); cache stampede basics (06); leases (16); counter drift and repair jobs (21).

---

## 1. High-level design

```
                         Clients (web, mobile)        CDN (logged-out thread pages, 5-10 s)
                               |                                   |
                               v                                   v
                  +--------------------------------------------------------+
                  |  API Gateway (authn, rate limits)                      |
                  +------+--------------------+--------------------+-------+
                         |                    |                    |
              GET thread |        POST comment|           PUT vote |
                         v                    v                    v
              +--------------------+  +----------------+  +------------------+
              | Thread Read Service|  | Comment Service|  | Vote Service     |
              | stateless          |  | stateless      |  | stateless        |
              | local 2 s cache +  |  +-------+--------+  +--------+---------+
              | single-flight      |          |                    |
              +--+------+-------+--+          | tx: comment +      | tx: vote row +
                 |      |       |             | comment_score +    | outbox (delta)
     window      |      | bodies|             | outbox             v
     (gRPC,      |      v       |             v            +----------------+
     consistent  |  +--------+  |     +----------------+   | PostgreSQL     |
     hash by     |  | Redis  |  |     | PostgreSQL     |   | votes          |
     post_id)    |  | windows|  |     | comments       |   | shard: user_id |
                 |  | bodies |  |     | shard: post_id |   +-------+--------+
                 v  +--------+  |     | comment,       |           | CDC
     +-----------------------+  |     | comment_score, |           v
     | Tree Service (stateful|  |     | aggregator_    |   +----------------+
     | in-memory snapshots)  |<-+-----| offset         |   | Kafka          |
     | ThreadSkeleton per    | cold   +---+--------^---+   | vote.deltas    |
     | active thread         | load       | CDC    |       | key = post_id, |
     +-----------^-----------+            v        |       | partition =    |
                 |               +----------------+|       | logical shard  |
                 |               | Kafka          ||       +-------+--------+
                 |               | thread.changes ||               |
                 +---------------| (comments)     ||               v
                 |  broadcast    +----------------+|      +------------------+
                 |  consume                        +------| Score Aggregator |
                 |               +----------------+  one  | batch, coalesce, |
                 +---------------| Kafka          |  tx   | offset in DB     |
                                 | thread.score-  |<------+------------------+
                                 | updates        |  absolute (ups, downs, seq)
                                 +----------------+
```

### Read flow (thread page)

1. Thread Read Service looks up the rendered window for `(postId, sort)` in its in-process cache (hard TTL 2 s), then in Redis (soft TTL 3 s, hard TTL 60 s).
2. On a miss or soft expiry, **one** caller per pod rebuilds (single-flight); others get the stale copy or wait on the same future. Across pods, a short `SET NX PX` refresh token keeps it to one rebuilder per key (lease mechanics: topic 16).
3. Rebuild: call the Tree Service pod that owns the thread (consistent hash on `post_id`) for the window: an ordered list of about 200 `(commentId, depth, ups, downs, hiddenChildIds)`.
4. Hydrate bodies and authors by multi-get from Redis (cache-aside, keyed by comment id; fall back to the comment shard by primary key).
5. Render a flat, pre-ordered list with a `depth` per item, compress, store, return.
6. For logged-in users the client makes one extra call, `GET /v1/posts/{id}/my-votes` (one range read on the user's vote shard), and overlays arrows and its own delta. Personal data is never in the shared cached window.

### Write flow (comment)

1. Comment Service validates the parent (same post, exists), then in one transaction on the post's shard inserts `comment`, a zeroed `comment_score` row, and an outbox row.
2. CDC publishes to `thread.changes`, key `post_id`. Every Tree Service pod consumes the whole topic and applies events for threads it holds.
3. The response returns the created comment; the client inserts it locally (read-your-writes without touching the shared cache).

### Write flow (vote)

1. `PUT /v1/comments/{id}/vote {direction}` reaches Vote Service. One transaction on the **user's** shard: lock the existing vote row if any, compute `(upDelta, downDelta)`, write the vote row, write an outbox row. No-op if the direction is unchanged.
2. CDC publishes to `vote.deltas`, key `post_id`, partition aligned with the comment store's logical shard.
3. The aggregator polls up to 2,000 events, sums deltas per comment, and in one transaction on that shard applies them with a single `UPDATE ... FROM unnest(...)` and advances its stored offset.
4. After commit it publishes absolute `(commentId, ups, downs)` with a monotonic `seq` to `thread.score-updates`. Tree Service pods apply them at their next snapshot rebuild.

---

## 2. Low-level design

### API contracts

```
GET /v1/posts/{postId}/comments?sort=best|top|new|controversial&limit=200&depth=10
200: { "postId": 91, "sort": "best", "version": 48211, "generatedAt": "...",
       "items": [
         { "type": "comment",   "id": 7001, "parentId": null, "depth": 0, "ups": 5120, "downs": 310,
           "author": "u_ab", "body": "...", "createdAt": "..." },
         { "type": "comment",   "id": 7044, "parentId": 7001, "depth": 1, ... },
         { "type": "tombstone", "id": 7050, "parentId": 7001, "depth": 1 },
         { "type": "more",      "parentId": 7044, "depth": 2, "count": 37, "childIds": [7102, 7107, ...] }
       ] }

GET /v1/posts/{postId}/comments/more?ids=7102,7107,...&sort=best      # expand a stub by explicit ids
GET /v1/posts/{postId}/comments/{commentId}/subtree?depth=10          # "continue this thread"

POST /v1/posts/{postId}/comments          Headers: Idempotency-Key: <uuid>
Body: { "parentId": 7044, "body": "..." }
201:  { "id": 7391, "parentId": 7044, "depth": 2, "createdAt": "..." }

PUT /v1/comments/{commentId}/vote
Body: { "postId": 91, "direction": 1 }     # 1 | 0 | -1 : target state, not an action
200:  { "commentId": 7001, "direction": 1, "changed": true }

GET /v1/posts/{postId}/my-votes
200:  { "votes": { "7001": 1, "7044": -1 } }
```

The response is a flat list in display order, not nested JSON (J2).

### Schemas

Comment shard (PostgreSQL, sharded by `post_id`):

```sql
CREATE TABLE comment (
    comment_id  BIGINT       PRIMARY KEY,          -- time-ordered id with embedded shard
    post_id     BIGINT       NOT NULL,
    parent_id   BIGINT,                            -- NULL for top-level
    author_id   BIGINT       NOT NULL,
    depth       SMALLINT     NOT NULL,
    state       SMALLINT     NOT NULL DEFAULT 0,   -- 0 visible, 1 deleted by author, 2 removed
    body        TEXT         NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL,
    edited_at   TIMESTAMPTZ
);

-- One index serves both: (1) whole-thread structure load as an index-only scan on post_id,
-- (2) children-of-parent probes for the subtree query.
CREATE INDEX ix_comment_thread ON comment (post_id, parent_id, comment_id) INCLUDE (state);

-- Vote totals live apart from the wide comment row, with no index on the changing columns.
CREATE TABLE comment_score (
    comment_id  BIGINT      PRIMARY KEY,
    post_id     BIGINT      NOT NULL,
    ups         INT         NOT NULL DEFAULT 0,
    downs       INT         NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
) WITH (fillfactor = 70);                          -- room on the page for in-place (HOT) updates
CREATE INDEX ix_score_post ON comment_score (post_id);

-- Aggregator progress, one row per topic partition, on the shard that partition maps to.
CREATE TABLE aggregator_offset (
    topic         VARCHAR(64) NOT NULL,
    partition_id  INT         NOT NULL,
    next_offset   BIGINT      NOT NULL,
    PRIMARY KEY (topic, partition_id)
);
```

Vote shard (PostgreSQL, sharded by `user_id`):

```sql
CREATE TABLE vote (
    user_id     BIGINT      NOT NULL,
    post_id     BIGINT      NOT NULL,
    comment_id  BIGINT      NOT NULL,
    direction   SMALLINT    NOT NULL CHECK (direction IN (-1, 0, 1)),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, post_id, comment_id)     -- uniqueness and "my votes in this thread" in one index
);
-- plus the outbox table from topic 01
```

A comment belongs to exactly one post, so `(user_id, post_id, comment_id)` is unique exactly when `(user_id, comment_id)` is.

### Key classes

```java
/** Composite, used only for the small rendered window (about 200 items). */
public sealed interface ThreadItem permits CommentItem, TombstoneItem, MoreRepliesStub {
    int depth();
}
public record CommentItem(long id, Long parentId, int depth, int ups, int downs,
                          String author, String body, Instant createdAt) implements ThreadItem {}
public record TombstoneItem(long id, Long parentId, int depth) implements ThreadItem {}
public record MoreRepliesStub(long parentId, int depth, int count, long[] childIds) implements ThreadItem {}

/** Strategy for the sort key; all keys are mapped to non-negative floats (see Order.build). */
public interface SortKey {
    float key(int ups, int downs, int creationRank);

    SortKey BEST = (ups, downs, rank) -> wilsonLowerBound(ups, downs);
    SortKey NEW  = (ups, downs, rank) -> rank;

    static float wilsonLowerBound(int ups, int downs) {
        int n = ups + downs;
        if (n == 0) return 0f;
        double z = 1.281551565545;                       // 80% confidence
        double p = (double) ups / n;
        double centre = p + z * z / (2.0 * n);
        double margin = z * Math.sqrt(p * (1 - p) / n + z * z / (4.0 * n * n));
        return (float) Math.max(0.0, (centre - margin) / (1 + z * z / n));
    }
}
```

The in-memory tree itself (`ThreadSkeleton`, `Order`) is in section 4.1.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Comment store | PostgreSQL, adjacency list, sharded by `post_id` | One-shard, one-range-scan thread load; transactional comment + score row + outbox | **Closure table**: about 5x the rows and as much storage again (K2). **Materialised path**: unbounded key length, index row limits at depth (K2). **Nested sets**: every insert renumbers half the thread. **Cassandra, partition per post**: viable for the read shape (wide partition, clustering by comment id); rejected because the comment/score/outbox write wants a multi-row transaction. **Graph database**: the queries are "whole thread" and "one subtree", not arbitrary traversals |
| Vote store | PostgreSQL, sharded by `user_id` | Read-old-then-write delta under a row lock; megathread vote load spreads over all shards | **Shard by `post_id`**: a megathread makes one shard's vote writes hot and "my votes" is still local, but user-history is scatter. **Cassandra**: the delta needs the previous value atomically, which means lightweight transactions on every vote |
| Tree view | Stateful in-memory tier, immutable primitive-array snapshot per thread, consistent-hash routed | Zero per-request assembly; structure shared by all readers; one megathread lives on two pods, not four hundred | **Assemble per request** from DB or cache: allocation and bytes do not fit (A3, J3). **Tree blob in Redis**: multi-megabyte values block a single-threaded server and are rewritten constantly (A7). **Sorted sets per parent in Redis**: one set per comment with children, updated per vote; millions of tiny keys and no budgeted traversal |
| Window cache | Redis + 2 s in-process cache, time-based refresh | Megathread read rate decoupled from rebuild rate | **Invalidate on write**: at 2,100 writes/s the entry is never valid (J5) |
| Vote pipeline | Outbox + CDC to Kafka, delta events, batching aggregator with offset in the database | Vote ack decoupled from score rows; hot comments cost one row update per batch, not per vote | **Synchronous `score = score + 1`**: hot-row queue and bloat (K4). **Redis counters as truth**: fast, but not durable enough for "never lost" and still needs a flush path. **Per-event consumer transaction**: 333 events/s per partition (K6) |
| Score events to tree tier | Absolute `(ups, downs, seq)`, published after commit, not through an outbox | Idempotent and order-tolerant by `seq`; loss is healed by the next batch or periodic resync | Deltas here would need exactly-once into a volatile in-memory structure |
| Runtime | Java 21, Spring Boot 3, generational ZGC on the tree tier | Large long-lived arrays plus periodic multi-megabyte rebuilds without long pauses | G1 with small regions: the arrays are humongous allocations (J6) |

---

## 4. Production code and configuration

### 4.1 The shared tree snapshot and the iterative, budgeted walk

```java
/** Immutable snapshot of one thread. Built by one thread, published by reference, read by thousands. */
public final class ThreadSkeleton {
    static final int ROOT = -1, ORPHAN = -2;

    final long postId;
    final long scoreSeq;            // highest aggregator sequence folded into ups/downs
    final long[] ids;               // ascending comment_id == creation order
    final int[] parent;             // index into ids, ROOT for top-level, ORPHAN if the parent is unknown
    final int[] ups, downs;
    final byte[] state;
    final int[] childCount;
    private final Map<String, Order> orders = new ConcurrentHashMap<>();   // built lazily per sort

    static ThreadSkeleton build(long postId, long scoreSeq, long[] ids, long[] parentIds,
                                int[] ups, int[] downs, byte[] state) {
        int n = ids.length;
        int[] parent = new int[n], childCount = new int[n];
        for (int i = 0; i < n; i++) {
            if (parentIds[i] == 0) { parent[i] = ROOT; continue; }
            int p = Arrays.binarySearch(ids, parentIds[i]);     // do not assume parents sort before children
            parent[i] = p >= 0 ? p : ORPHAN;                    // hidden until the parent arrives
            if (p >= 0) childCount[p]++;
        }
        return new ThreadSkeleton(postId, scoreSeq, ids, parent, ups, downs, state, childCount);
    }

    Order order(String sortName, SortKey sort) {
        return orders.computeIfAbsent(sortName, k -> Order.build(this, sort));   // pure CPU, no I/O under the map lock
    }

    /** Pre-order walk with an explicit stack bounded by maxDepth: no recursion, no per-node objects besides output. */
    public List<WindowNode> window(Order order, int budget, int maxDepth) {
        List<WindowNode> out = new ArrayList<>(budget);
        int[] cursor = new int[maxDepth + 1];          // next sibling to visit at each depth
        int depth = 0;
        cursor[0] = order.firstTop;
        while (depth >= 0 && out.size() < budget) {
            int node = cursor[depth];
            if (node == -1) { depth--; continue; }      // this sibling list is exhausted; pop
            cursor[depth] = order.nextSibling[node];    // advance before descending
            boolean descend = depth < maxDepth && order.firstChild[node] != -1;
            out.add(new WindowNode(ids[node], depth, ups[node], downs[node], state[node],
                                   childCount[node], !descend && childCount[node] > 0));
            if (descend) cursor[++depth] = order.firstChild[node];
        }
        return out;     // caller turns "hasHiddenChildren" and budget cut-offs into MoreRepliesStub items
    }
    // constructor omitted: assigns the final fields
}

/** Child lists in sort order as two int arrays (first-child / next-sibling), one pair per sort. */
final class Order {
    final int firstTop;
    final int[] firstChild, nextSibling;

    static Order build(ThreadSkeleton s, SortKey sort) {
        int n = s.ids.length;
        long[] packed = new long[n];
        for (int i = 0; i < n; i++) {
            float key = sort.key(s.ups[i], s.downs[i], i);                 // non-negative by contract
            packed[i] = ((long) Float.floatToIntBits(key) << 32) | i;      // sort primitives, no boxing
        }
        Arrays.sort(packed);                                               // ascending by key
        int[] firstChild = new int[n], nextSibling = new int[n];
        Arrays.fill(firstChild, -1);
        int firstTop = -1;
        for (long p : packed) {                    // lowest key first, so the highest ends at the head of each list
            int i = (int) p;
            int parent = s.parent[i];
            if (parent == ThreadSkeleton.ORPHAN) continue;
            if (parent == ThreadSkeleton.ROOT) { nextSibling[i] = firstTop; firstTop = i; }
            else { nextSibling[i] = firstChild[parent]; firstChild[parent] = i; }
        }
        return new Order(firstTop, firstChild, nextSibling);
    }
    // constructor omitted
}
```

Notes:
- The bit trick relies on `Float.floatToIntBits` being order-preserving for non-negative floats. *Top* (which can be negative) adds a fixed offset before conversion.
- This walk is plain depth-first, so one huge first branch can eat the budget. Production adds a per-parent child cap (for example 10 at depth 1, 3 deeper) and emits a stub for the remainder; the structure is the same.
- Memory per 100,000 comments: ids 8 + parent 4 + ups 4 + downs 4 + state 1 + childCount 4 = 25 bytes per node, plus 8 bytes per node per built sort. With two sorts in use: about 4 MB.

### 4.2 In-process request collapsing

```java
public final class SingleFlight<K, V> {
    private final ConcurrentHashMap<K, CompletableFuture<V>> inFlight = new ConcurrentHashMap<>();

    public CompletableFuture<V> run(K key, Supplier<CompletableFuture<V>> loader) {
        CompletableFuture<V> mine = new CompletableFuture<>();
        CompletableFuture<V> existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) return existing.copy();          // waiter: its cancel/timeout cannot touch the shared future

        try {
            loader.get().whenComplete((value, error) -> {
                inFlight.remove(key, mine);                     // never cache the outcome here, success or failure
                if (error != null) mine.completeExceptionally(error);
                else mine.complete(value);
            });
        } catch (Throwable t) {                                 // loader threw synchronously
            inFlight.remove(key, mine);
            mine.completeExceptionally(t);
        }
        return mine.copy();
    }
}

// Usage in Thread Read Service
public CompletableFuture<RenderedWindow> window(long postId, String sort) {
    RenderedWindow local = localCache.getIfPresent(new WindowKey(postId, sort));
    if (local != null) return CompletableFuture.completedFuture(local);
    return singleFlight.run(new WindowKey(postId, sort), () -> loadOrRebuild(postId, sort))  // has its own deadline
            .orTimeout(150, TimeUnit.MILLISECONDS)                                           // this caller's patience only
            .exceptionally(e -> staleOrThrow(postId, sort, e));                              // serve stale within hard TTL
}
```

### 4.3 Casting a vote: delta against the locked old state

```java
@Service
public class VoteService {
    private final VoteRepository votes;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)                                    // on the user's shard; no remote calls inside
    public VoteResult cast(long userId, long postId, long commentId, int direction) {
        for (int attempt = 0; attempt < 2; attempt++) {
            Integer old = votes.lockDirection(userId, postId, commentId);      // SELECT direction ... FOR UPDATE
            if (old == null) {
                if (direction == 0) return VoteResult.unchanged(0);
                if (votes.insertIfAbsent(userId, postId, commentId, direction) == 0) {
                    continue;          // a concurrent double-tap inserted first and has committed; re-read and compare
                }
                old = 0;
            } else if (old == direction) {
                return VoteResult.unchanged(direction);                         // retry or duplicate: no event
            } else {
                votes.updateDirection(userId, postId, commentId, direction);
            }
            int upDelta   = (direction == 1 ? 1 : 0)  - (old == 1 ? 1 : 0);
            int downDelta = (direction == -1 ? 1 : 0) - (old == -1 ? 1 : 0);
            outbox.save(OutboxRecord.voteDelta(postId, commentId, userId, upDelta, downDelta));
            return VoteResult.changed(direction);
        }
        throw new ConcurrentVoteException(userId, commentId);
    }
}
```

```sql
-- insertIfAbsent
INSERT INTO vote (user_id, post_id, comment_id, direction)
VALUES (:userId, :postId, :commentId, :direction)
ON CONFLICT (user_id, post_id, comment_id) DO NOTHING;
```

### 4.4 Batching aggregator with the offset in the database

```java
@Component
class VoteDeltaListener extends AbstractConsumerSeekAware {
    private final ScoreBatchWriter writer;
    private final AggregatorOffsets offsets;

    @KafkaListener(topics = "vote.deltas", groupId = "score-aggregator", batch = "true")
    public void onBatch(List<ConsumerRecord<Long, VoteDelta>> records) {
        Map<Integer, List<ConsumerRecord<Long, VoteDelta>>> byPartition = records.stream()
                .collect(Collectors.groupingBy(ConsumerRecord::partition, LinkedHashMap::new, Collectors.toList()));
        byPartition.forEach(writer::apply);            // one DB transaction per partition == per shard
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);
        assignments.keySet().forEach(tp ->             // the database, not Kafka, says where to resume
                offsets.find(tp.partition()).ifPresent(o -> callback.seek(tp.topic(), tp.partition(), o)));
    }
}

@Component
class ScoreBatchWriter {
    private final AggregatorOffsets offsets;
    private final ScoreRepository scores;
    private final ScoreUpdatePublisher publisher;

    @Transactional(timeout = 5)                        // routed to the shard that owns this partition
    public void apply(int partition, List<ConsumerRecord<Long, VoteDelta>> records) {
        long expected = offsets.current(partition);                    // SELECT next_offset
        long last = records.get(records.size() - 1).offset();
        if (last < expected) return;                                   // whole batch already applied

        Map<Long, int[]> sums = new HashMap<>();                       // commentId -> {upDelta, downDelta}
        for (ConsumerRecord<Long, VoteDelta> r : records) {
            if (r.offset() < expected) continue;                       // redelivered prefix
            int[] s = sums.computeIfAbsent(r.value().commentId(), k -> new int[2]);
            s[0] += r.value().upDelta();
            s[1] += r.value().downDelta();
        }
        sums.values().removeIf(s -> s[0] == 0 && s[1] == 0);           // up then retract inside one batch: no write

        List<ScoreRow> updated = scores.applyDeltas(sums);             // one statement, RETURNING absolute values

        // Compare-and-set on the offset fences a zombie that lost this partition in a rebalance.
        if (offsets.advance(partition, expected, last + 1) == 0) {
            throw new FencedAggregatorException(partition, expected);  // rolls back the score update too
        }
        publisher.afterCommit(partition, last + 1, updated);           // absolute (ups, downs), seq = last + 1
    }
}
```

```sql
-- applyDeltas: ids are bound in ascending order; arrays via Connection.createArrayOf
UPDATE comment_score s
   SET ups = s.ups + d.up_delta,
       downs = s.downs + d.down_delta,
       updated_at = now()
  FROM unnest(?::bigint[], ?::int[], ?::int[]) AS d(comment_id, up_delta, down_delta)
 WHERE s.comment_id = d.comment_id
RETURNING s.comment_id, s.post_id, s.ups, s.downs;

-- advance
UPDATE aggregator_offset SET next_offset = :next
 WHERE topic = 'vote.deltas' AND partition_id = :partition AND next_offset = :expected;
```

### 4.5 Consumer configuration for batching

```yaml
spring:
  kafka:
    listener:
      type: batch
      ack-mode: batch                 # Kafka offsets are still committed, but only for lag tooling
    consumer:
      enable-auto-commit: false
      max-poll-records: 2000          # upper bound of one coalesced statement
      fetch-min-size: 262144          # 256 KB: wait for a real batch ...
      fetch-max-wait: 200ms           # ... but never longer than this; bounds added staleness
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 60000
        session.timeout.ms: 45000
```

Tree Service consumers of `thread.changes` and `thread.score-updates` do not share a group: each pod uses its own group id (or manual assignment of all partitions) and starts from the latest offset, because every pod must see every event and a restarted pod rebuilds from the database anyway.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Tree storage model

| Model | Insert a reply | Read whole thread | Read one subtree | Storage overhead |
|---|---|---|---|---|
| Adjacency list (`parent_id`) | One row | One range scan **if** every row carries `post_id`; otherwise recursive | Recursive query, one index probe per parent | One 8-byte column |
| Materialised path | One row, path = parent's path + own id | Range scan | Prefix range scan | Path grows with depth: about 14 bytes per level, in the row and again in the index |
| Closure table | One row per ancestor plus self: `depth + 1` rows | Join | Single indexed lookup | About 5 rows per comment at average depth 4 (K2) |
| Nested sets | Renumber `left`/`right` of every node to the right: O(n) writes under a thread-wide lock | Range scan in tree order | Range scan | Two integers |

**Choose the adjacency list, plus `post_id` and `depth` on every row.** The reasoning:
- The dominant read is "the whole thread's structure", and with `post_id` that is one index-only range scan on one shard. No recursion is needed to *load* a tree, only to *walk* it, and the walk happens in memory.
- Writes are the cheapest possible and never touch other rows, which matters at 100 comments/s on one thread.
- The one thing adjacency lists are bad at, subtree reads, is rare ("continue this thread"), bounded, and usually served from the in-memory snapshot. The database fallback is a depth-limited recursive query (K1).
- Nested sets are disqualified by write cost. Closure tables and paths buy a cheap subtree read we mostly do not need, at a storage and write cost we would pay on every comment.

`depth` is stored so that depth limits and UI indentation do not require a walk to the root.

#### A2. Sharding

- **Comments by `post_id`.** (a) A whole thread, its scores, and any subtree are on one shard. A megathread is 100,000 x 0.7 KB = 70 MB, which is small; it is hot by request rate, and requests do not reach the database.
- **Votes by `user_id`.** The megathread's 2,000 votes/s come from 2,000 different users and spread across every vote shard. The uniqueness constraint is local. (b) "My votes in this thread" is one range read on the primary key prefix `(user_id, post_id)`.
- (c) **All comments by a user** is a different access path and gets its own read model keyed by `author_id`, fed from `thread.changes` (the same CQRS move as topic 01, A1). Do not add an `author_id` index and scatter across comment shards.
- (d) **Totals for a comment** are never computed by counting vote rows (they are on other shards). They are maintained in `comment_score` on the comment's shard by the aggregator.

The consequence to state out loud: a vote and its effect on the score live on different shards, so they cannot share a transaction. The outbox on the vote shard plus an effectively-once aggregator is what replaces it.

#### A3. The megathread

Why the simple options fail, at 30,000 views/s on a 100,000-comment thread:

| Approach | Per request | At 30,000/s |
|---|---|---|
| Load all rows from the database | 100,000 x 0.7 KB = 70 MB | 2.1 TB/s. Not a real number |
| Load only structure (id, parent, score: about 40 bytes) from DB or cache | 4 MB | 120 GB/s over the network, plus assembly (J3) |
| Structure in memory, fetch 200 bodies from Redis | 200 x 0.7 KB = 140 KB | 4.2 GB/s out of Redis, 6 million key lookups/s |
| Cached rendered window, fetched per request from Redis | about 40 KB compressed | 1.2 GB/s from Redis: still too much for one hot key |

What works is two levels, each cached at the granularity where sharing is highest:

1. **Structure**: one immutable snapshot per thread in the tree tier (about 4 MB), on two pods. A window is a walk over about 200 nodes: microseconds, no I/O.
2. **Rendered window** per `(post, sort)`: built at most once per soft-TTL interval globally, stored in Redis, and held in each read pod's local cache for 2 seconds. With 200 read pods and 4 sorts that is at most 200 x 4 / 2 = 400 Redis fetches/s of 40 KB = 16 MB/s, independent of the view rate. Logged-out traffic is absorbed further out by the CDN.

The remaining 1.2 GB/s is response egress to clients, which is the actual work. Personalisation (arrows) is a separate small call so the big object stays shareable.

#### A4. Bottlenecks and single points of failure

| Component | State | On loss | Mitigation |
|---|---|---|---|
| Thread Read Service | Local 2 s cache | Nothing | Stateless, N+2 |
| Redis (windows, bodies) | Derived | Windows rebuild from the tree tier; body lookups fall to primary-key reads | Cluster with replicas; serve stale local copies; bulkhead on DB fallback (06) |
| **Tree Service pod** | In-memory snapshots | Its threads are reloaded by the next pod on the hash ring; a megathread reload is a 100,000-row scan | Each thread on two ring positions; reload concurrency capped; megathread snapshots also persisted as a blob for fast warm-up (J7) |
| Comment shard primary | Source of truth for a set of posts | Those posts cannot take comments; scores stop moving; reads continue from snapshots and caches | Synchronous replica, automated failover |
| Vote shard primary | Source of truth for a set of users | Those users cannot vote | Same |
| CDC connectors | Position | Events stop; votes are safe in the outbox; scores lag | Topic 01, A4 (slot retention guards) |
| Score aggregator | Offset row in the database | Lag grows; catch-up is fast (K7) | Several instances, cooperative rebalancing |

**Catching a snapshot up with the database without gaps or double application.** A tree pod consumes both change topics continuously. To load thread T:

1. Mark T as *loading* and start **buffering** events for it.
2. In one `REPEATABLE READ` read-only transaction on the post's shard, read the structure (index-only scan on `ix_comment_thread`), the scores, and the `aggregator_offset.next_offset` for T's partition. That offset is the snapshot's `scoreSeq`.
3. Build the snapshot, then replay the buffer and keep applying live events with idempotent rules: a comment event is insert-if-absent by `comment_id`; a score update is applied only if its `seq` is greater than `scoreSeq`.

Buffering before reading closes the gap (an event that commits during the read is either in the read or in the buffer, possibly both), and the idempotent rules absorb the overlap. Because score updates are absolute values with a sequence, a lost update is healed by the next batch that touches the comment; a periodic full reload of long-lived hot threads (every few minutes) bounds any residue.

#### A5. Consistency

Needs read-your-writes: the user's own vote direction, the user's own new comment, the user's own edit or delete. May lag: everyone else's comments (a second or two), scores and ranking (seconds), counts on stubs.

Anomalies and their handling:

1. **"My reply vanished."** The cached window predates the reply. The create call returns the full comment and the client inserts it under its parent locally; on reload within a short interval the client re-merges it from local state. The shared window is never patched per user.
2. **Arrow lit, score unchanged (or the reverse).** Arrow state comes from the vote shard and is immediate. The score in the window lags. The client adds its own delta to the displayed number; when the window later includes the vote, the client stops adding. To keep that simple the window carries a `generatedAt`, and the client drops local deltas older than a few window generations.
3. **Reply to a comment the tree has not seen.** Within a thread both events are on one partition in commit order, so in steady state the parent always arrives first. During a cold load the buffer can hold a child whose parent is in neither the read nor the buffer only if the parent was deleted, or on a different snapshot boundary. The builder marks such nodes `ORPHAN` and hides them until the parent appears, never drops them.
4. **Deleted parent.** Deleting a comment with children changes `state`, not structure. It renders as a tombstone so the subtree stays attached. Hard removal happens only for leaves.
5. **Count mismatch**: the post header says 100,412 comments and the tree has 100,398. Different derived views with different lags; acceptable, not worth coupling.

Never acceptable: a vote acknowledged and then lost, or one user's vote counted twice. Those are properties of the vote row, the outbox, and the aggregator (K3, K6, K8), not of any cache.

#### A6. Sorting

- **Not in SQL.** The page order is not a global order by score: it is "siblings ordered by score, under their parent, cut by a budget". An index on `(post_id, score)` cannot produce it, and it makes every vote a multi-index update (K4). The database's job is to return structure and counts.
- **At snapshot build time**, per sort actually requested: one O(n log n) pass over primitive arrays (about 10 ms for 100,000 nodes), producing first-child/next-sibling arrays. Requests then only walk.
- **Per request**: nothing but the bounded walk.

*Top* needs only `ups - downs`. *Best* ranks by the lower bound of a confidence interval on the upvote fraction (Wilson score), so a comment at 9 up / 1 down outranks one at 60 up / 40 down, and a comment with 1 up / 0 down does not outrank one with 500 up / 20 down. *Controversial* rewards volume with balance. Both need **ups and downs stored separately**; a net score column loses the information. *New* is creation order, which is id order.

Keeping the sort a pure function of `(ups, downs, age)` evaluated in memory means changing a ranking formula is a deploy, not a backfill.

#### A7. [Staff] Migration from the tree blob

**Why the legacy design fails.** Read-modify-write of a multi-megabyte blob under a distributed lock: at 100 comments/s each writer needs the lock, a 5 MB read, a 5 MB write. Writers queue; lock leases expire while a holder is paused (GC, network), two writers overlap, the later write overwrites the earlier one, and a comment disappears from the tree though its row exists. Throughput is bounded by blob size, and it gets worse as the thread grows.

**This week (mitigation, no new architecture):** make tree updates **single-writer per post**. Comment creation stops touching the blob; it enqueues `(post_id, comment_id, parent_id)` to a topic keyed by `post_id`, and one consumer per partition applies updates to the blob. No lock, no lost updates, and the consumer can batch a hundred additions into one rewrite. A repair job re-adds comments whose rows exist but are missing from blobs.

**The migration:**
1. **Make rows the source of truth.** Ensure every comment row has `post_id`, `parent_id`, `depth`; backfill; add `ix_comment_thread` concurrently.
2. **Build the tree tier as a pure derivation** from rows plus the change stream. It owns no data, so it can be wrong without loss.
3. **Shadow read.** For a sample of requests, compute the window both ways and compare the ordered id lists. Track mismatch rate by cause (lag, orphan handling, sort ties). Expect non-zero noise from timing; drive the systematic causes to zero.
4. **Ramp by cohort, behind a flag per post-size bucket.** Small threads first (highest volume, lowest risk, validates correctness), megathreads last but before the next predictable event, with a kill switch back to the blob path.
5. **Stop writing blobs** only after a full rollback window; delete later.
6. Separately move scores: introduce `comment_score` and the aggregator in shadow (compare against the old counters), then switch readers.

Risks to name: the two systems tie-break equal scores differently, so comparisons need a tolerance; the old system may have silently missing comments that "appear" after migration, which support should know about in advance.

### Java, Spring Boot, and concurrency

#### J1. N+1 tree assembly

**Query count.** One query for top-level comments. Then `load()` runs once per comment and issues two queries: `findById` and `findByParentId`. For 5,000 comments: 1 + 2 x 5,000 = **10,001 queries**. At 0.5 ms each that is about 5 seconds, serial, for one page.

**Transaction and connections.** `thread()` is not transactional and calls `load()` on `this`, so the proxy is bypassed and `@Transactional(readOnly = true)` is never applied (topic 01, J2). Each repository call runs in its own transaction: 10,001 connection checkouts, no consistent snapshot across them (a comment inserted mid-assembly can appear as a child whose parent row was read earlier, or the reverse), and no shared persistence context to avoid re-reading. If it *were* transactional, one connection would be pinned for five seconds, which is the pool-exhaustion shape from topic 01, J1.

**Rewrite.** One query for the structure, one batched query for the bodies you will actually show:

```sql
SELECT comment_id, parent_id, state FROM comment WHERE post_id = :postId;          -- index-only scan
SELECT comment_id, author_id, body, created_at, edited_at
  FROM comment WHERE comment_id = ANY(:visibleIds);                                 -- about 200 rows
```

Assembly is two linear passes: map id to index, then link each node into its parent's child list (section 4.1). O(n), no recursion, no per-node query. Use a projection (interface or record, or plain JDBC), not managed entities: 100,000 entities in a persistence context cost dirty-checking snapshots and memory for nothing. And for any thread worth worrying about, this load happens once per snapshot, not per request.

#### J2. Recursion depth

**Failure 1.** Recursive assembly or traversal uses one Java stack frame (or several) per level. Default thread stacks are on the order of 512 KB to 1 MB depending on platform; a few thousand to ten-odd thousand frames of a method with locals and a stream pipeline overflows it. A 12,000-deep chain throws `StackOverflowError` on whichever thread handles the request. It is an `Error`, not an `Exception`, so ordinary handlers may not translate it and the stack trace itself is enormous.

**Failure 2.** A nested response (`children: [ { children: [ ... ] } ]`) makes the JSON serializer recurse per level too. Recent Jackson versions also enforce a maximum nesting depth (1,000 by default for parsing since 2.15, and a matching write-side limit in later releases; check your version), so it fails with a constraint exception before the stack does. Every client parser has the same problem.

**Structural fixes.**
- Traverse iteratively with an explicit stack whose size is the *display* depth limit (section 4.1 uses `maxDepth + 1` ints). The data's depth is then irrelevant to stack usage.
- Return a **flat pre-ordered list with a `depth` field**. The client indents; nothing nests.
- Cap display depth (about 10) and emit a "continue this thread" stub that re-roots the view at that comment.
- Optionally cap stored depth too (reject replies beyond, say, 1,000) as abuse control; `depth` on the row makes that a constant-time check.

**Why not `-Xss`.** It moves the cliff and multiplies reserved stack by every platform thread; the attacker adds another thousand replies. With virtual threads the stack is heap-allocated and grows on demand, so deep recursion costs heap and copying on every mount/unmount instead of failing fast, and it is still bounded. Neither changes the fact that input depth must not control stack depth.

#### J3. Allocation

**Per request.** An object-per-node graph: `CommentNode` (header 12–16 bytes, id, two references, two ints: about 40 bytes), a child `ArrayList` for nodes that have children (about 40 bytes plus backing array), and a `HashMap<Long, CommentNode>` entry (about 32 bytes) plus a boxed `Long` key (16–24 bytes). Call it **150 bytes per node**: 100,000 nodes is about **15 MB per request**, before deserializing the rows that fed it (several times that again).

**Rate.** At 100 requests/s: 1.5 GB/s. At the megathread's 30,000/s: 450 GB/s, which simply cannot run.

**GC effect.** Young collections run many times a second. Worse, these graphs are not short-lived garbage in the collector's sense: each lives for the duration of a request (tens of milliseconds, longer under load) and is large, so a collection that occurs mid-request finds it reachable and copies it to survivor space or promotes it. Promotion of 15 MB graphs at high rate fills the old generation with garbage that only a mixed or full collection reclaims. Latency rises, requests live longer, more survives: a positive feedback loop (allocation-rate GC pressure in general: topic 06).

**Redesign.** Build the structure **once per snapshot version** and share it, immutable, across all requests:
- Struct-of-arrays over primitives: `long[] ids`, `int[] parent`, `int[] ups`, `int[] downs`, `byte[] state`, `int[] childCount`, and per sort `int[] firstChild`, `int[] nextSibling`. Indices instead of references, no boxing, no per-node headers.
- 25 bytes per node plus 8 per built sort: about **4 MB** for 100,000 comments with two sorts, as roughly ten long-lived arrays.
- A request allocates one small `int[]` cursor and the 200-element output list. Per-request allocation drops from megabytes to a few kilobytes.

It also improves locality: a walk touches a few contiguous arrays rather than chasing pointers across the heap.

#### J4. Request collapsing

Code in section 4.2.

**Why not `computeIfAbsent(key, k -> load())`.** The mapping function runs while holding the lock on that hash bin. A slow load blocks every other operation that hashes to the same bin (unrelated keys), and a loader that touches the same map can throw `IllegalStateException: Recursive update` or deadlock. Put a cheap placeholder future in the map with `putIfAbsent`, and run the load outside.

**Failure and slowness.** All waiters share the outcome, so one failed load fails 400 requests at once: collapsing amplifies failures as well as successes. Rules:
- Remove the entry when the load completes, **success or failure**. This is collapsing, not caching; a cached failure would poison the key.
- Give the shared load its own deadline, shorter than any caller's patience, so one stuck load cannot hold a growing crowd.
- On failure, waiters fall back to the stale window (hard TTL) rather than erroring.
- If loads keep failing, every expiry triggers a fresh attempt. A circuit breaker around the loader (topic 02/06) or brief negative caching stops a retry treadmill against a sick dependency.

**Cancellation and timeouts.** If callers receive the shared future itself, one caller's `cancel()` or `orTimeout()` completes it exceptionally for everyone. Hand out `copy()` (or `thenApply(identity)`), so each caller's timeout affects only its own view. The underlying load continues for the others.

**Versus `@Cacheable(sync = true)`.** That synchronizes loading per key inside the cache provider and stores the result; it blocks the calling thread (fine on virtual threads, a thread-pool cost on platform threads), is tied to the cache's semantics and provider support, and gives you no hook for "serve stale while one refreshes". Hand-rolled single-flight composes with soft TTLs and async code.

**What neither solves.** They collapse within one JVM. With 200 pods, an expiry still produces 200 rebuilds. Options: a cross-process lease or refresh token in the cache (topic 16); or **route the work to few places**, which is what the tree tier does: every pod's rebuild for a post lands on the same one or two tree pods, where the window walk is microseconds against a shared snapshot. Collapsing matters most where the collapsed work is expensive; make it cheap and the residual duplication stops mattering.

#### J5. Pattern selection

**Composite: where it fits.** At the edge of the system, for the rendered window: `ThreadItem` with `CommentItem`, `TombstoneItem`, and `MoreRepliesStub` as a sealed hierarchy. Rendering, permission filtering, and serialization treat items uniformly, and pattern matching makes adding an item type a compile-time-checked change. About 200 small objects per rebuild: irrelevant cost.

**Where it hurts.** As the storage or in-memory model of the whole thread. A node object with a list of child node objects means per-node headers, boxed keys, pointer chasing, and recursive algorithms (J2, J3). The conceptual model is still a composite; the representation is flat arrays, and the wire format is a flat pre-ordered list with depths.

**Stubs and placeholders.** A "more replies" stub is a leaf that stands for an unexpanded sibling run: it carries the parent, the count, and the explicit hidden child ids (K7). A deleted comment with replies is a `TombstoneItem` that keeps its id and position so the subtree stays attached; its body and author are not sent.

**Why Cache-Aside fails for the megathread's tree.** Cache-aside is "read through on miss, delete on write". Here:
- Writes arrive at 2,100/s for that key. Delete-on-write means the entry is invalid essentially always, so every read is a miss.
- A miss costs a 100,000-row rebuild, by every concurrent reader.
- The delete/populate race leaves stale entries (topic 16).

The replacement is a **materialised view maintained from the change stream** (the tree snapshot) plus **refresh-ahead with bounded staleness** for the rendered window: the window is recomputed on a clock (soft TTL of a few seconds), by one refresher, while everyone else reads the previous version. Writes do not invalidate anything; they flow into the next rebuild. Staleness becomes a tunable, not an emergent property of load.

Cache-aside remains right for **comment bodies**: small, keyed by id, changed rarely (edits), cheap to reload by primary key.

#### J6. Concurrent readers and a mutating tree

| Approach | Readers | Writers | Verdict |
|---|---|---|---|
| `ReentrantReadWriteLock` around a mutable tree | Shared lock per walk; contended cache line on every acquire | Exclusive lock stalls all readers; 2,100 writes/s means constant writer pressure and reader latency spikes | Rejected |
| **Fully immutable snapshot, swapped by reference** | Read one `volatile`/`AtomicReference`, walk freely, no locks | A single builder thread accumulates changes and publishes a new snapshot every 1–2 s | Chosen |
| In-place score updates, copy-on-write for structure | Lock-free | Scores written into shared arrays; structure rebuilt only on new comments | An optimisation if rebuild garbage becomes a problem |

**Visibility.** A reader must see either the old snapshot or the new one, complete. With the immutable approach that follows from two rules: all arrays are populated before the object is constructed, referenced only from `final` fields, and never written afterwards; and the snapshot is published through a `volatile` field or `AtomicReference`. A reader holds its reference for the whole request, so a swap mid-walk cannot mix versions. The lazily built `Order` per sort is derived only from the snapshot's own arrays, so it is equally safe.

The in-place variant needs more care: plain `int[]` writes are atomic per element but not guaranteed visible to other threads without a happens-before edge, and a reader can see scores from two different batches in one walk. For display scores that is tolerable; if chosen, use `VarHandle` release/acquire access or `AtomicIntegerArray`, and accept that sort orders are computed from a slightly inconsistent cut.

**Garbage cost.** A full rebuild of a 100,000-node snapshot allocates about 4–6 MB every 2 seconds: 2–3 MB/s per megathread. Twenty concurrent very hot threads on one pod is 40–60 MB/s, all in large arrays that under G1 are humongous allocations (an object of at least half a region goes straight to old-generation regions). Bounds:
- Rebuild on a timer only for threads with pending changes, and at a rate tied to how hot the thread is (2 s for megathreads, on demand with a 1 s debounce for the rest).
- Run generational ZGC on this tier, or G1 with a region size large enough that these arrays are not humongous (`-XX:G1HeapRegionSize=16m` or 32m on a 16 GB+ heap).
- If it still matters, chunk the arrays (for example 4,096 nodes per chunk) and share unchanged chunks between versions, so a rebuild copies only chunks that changed.

Start with the simple version and measure; the chunked version is real complexity.

#### J7. [Staff] Sizing and cold start

**Sizing.** Suppose 3 million distinct threads are viewed in an hour, averaging 60 comments (the mean is pulled up by the tail; the median is 15). Per thread: 60 x (25 + 8) bytes = about 2 KB of arrays plus about 1.5 KB of object and map overhead, so roughly 4 KB. Total: 3M x 4 KB = 12 GB. Add 50 megathreads at 5 MB = 0.25 GB. Hold each thread on two pods: about 25 GB. Twelve pods with a 16 GB heap and a 6 GB snapshot budget each give 72 GB of capacity, which leaves room for skew and for rebuild garbage.

**Eviction.** A Caffeine cache with `maximumWeight` and a weigher that returns the snapshot's array bytes (not entry count: one megathread weighs as much as a thousand ordinary threads), plus expire-after-access of about 30 minutes. Evicting a megathread while it is hot would be absurd, so weight eviction is acceptable only because access recency protects hot entries; alert if evictions occur for entries accessed within the last minute.

**Routing.** Consistent hashing on `post_id` with virtual nodes; each thread maps to two successive pods; the read tier picks the first healthy one. Use bounded-load hashing so that one megathread's request rate does not combine with a hot neighbourhood on the ring. Adding or removing a pod moves about 1/N of threads.

**The deploy.** Restarting all pods in ten minutes means each restart drops a twelfth of the snapshots and shifts their keys to neighbours, which cold-load them; then the restarted pod comes back empty and takes its keys back, cold again. For ordinary threads that is thousands of small scans, absorbed easily. For the megathread it is a 100,000-row scan (hundreds of milliseconds) on each owner change, during which window rebuilds for it cannot proceed, and if both replicas restart close together there is no warm copy.

What to build:
- **Serve stale** rendered windows from Redis (hard TTL 60 s) whenever the tree tier is loading; readers never wait on a cold load.
- **Cap cold-load concurrency** per pod (a semaphore of a few dozen) with single-flight per thread, so a restart cannot open hundreds of scans on one shard.
- **Persist megathread snapshots** as a compact blob (object storage or Redis, a few megabytes, written every 30 s). A warm start reads the blob and replays the stream from the blob's sequence instead of scanning.
- **Readiness gating**: a pod reports ready only after it has loaded the threads in the current "hot list" (top N by request rate, published by the fleet).
- **Deploy discipline**: one pod at a time with a pause at least as long as the hot-list warm-up, never both replicas of the ring neighbourhood together, and no deploys during scheduled events.
- A game-day that restarts the megathread's primary owner under load.

### Database, transactions, and Kafka

#### K1. Recursive CTE

```sql
WITH RECURSIVE subtree AS (
    SELECT c.comment_id, c.parent_id, 0 AS lvl
      FROM comment c
     WHERE c.post_id = :postId AND c.comment_id = :rootId
  UNION ALL
    SELECT c.comment_id, c.parent_id, s.lvl + 1
      FROM comment c
      JOIN subtree s ON c.parent_id = s.comment_id
     WHERE c.post_id = :postId            -- keeps every iteration on one shard and on the composite index
       AND s.lvl < :maxDepth
)
SELECT comment_id, parent_id, lvl FROM subtree LIMIT 500;
```

Then fetch bodies for the returned ids by primary key in a second statement.

**Index.** `ix_comment_thread (post_id, parent_id, comment_id)`: each recursive step is an index probe "children of these parents within this post". Without an index leading with the parent, every iteration is a scan of the post's rows (or the table), so a subtree of depth d costs d scans.

**Pitfalls.**
- **Termination and cycles.** A tree should have no cycles, but one bad write or migration bug produces an infinite loop. Always bound by depth; PostgreSQL 14+ also offers a `CYCLE` clause. `UNION` (deduplicating) instead of `UNION ALL` also terminates but pays for a dedup at each step.
- **Row bound.** In PostgreSQL an outer `LIMIT` stops evaluation early because the CTE is produced lazily, but the documentation cautions against relying on that in general, and it does not hold if the outer query sorts or joins the result. The depth predicate is the real bound; on a wide subtree add a per-level cap in the application.
- **Planner estimates.** The planner cannot know how many rows recursion will produce and uses a rough guess. Joining the CTE directly to wide tables can pick a poor plan; selecting ids first and fetching bodies separately avoids it.
- **Shard routing.** Without the `post_id` predicate, a router may not be able to pin the recursive term to one shard.
- **Engine limits.** MySQL 8 stops at `cte_max_recursion_depth` (default 1,000) with an error; SQL Server's `MAXRECURSION` defaults to 100; PostgreSQL has no built-in limit. Know which you are on.
- **Breadth-first shape.** Results come level by level, not in display order; the application orders them.

**Wrong tool when:** you want the whole thread (one range scan by `post_id` is cheaper than any recursion and returns the same rows); the thread is hot (serve it from the snapshot); or you need display order by score (the database cannot produce it; A6). The CTE is the fallback for a cold, deep "continue this thread".

#### K2. Path and closure trade-offs, concretely

**Materialised path.**
- Indexing: a B-tree on a text path supports `LIKE 'a.b.%'` only with the C collation or `text_pattern_ops`; otherwise the prefix query scans. With PostgreSQL's `ltree` type, a B-tree supports ordering and equality and a GiST index supports ancestor/descendant operators.
- Size: a 64-bit id in base 36 is up to 13 characters; with a separator, 14 bytes per level. Average depth 4 is about 56 bytes in the row and again in the index. Fine.
- Depth 1,000: a 14 KB path. A PostgreSQL B-tree index entry must fit in roughly a third of an 8 KB page (about 2.7 KB), so the insert **fails with an index-row-size error** somewhere around depth 190. You must cap depth, hash the prefix, or keep the deep tail in a different structure. An attacker finds this limit for you.
- Sorting: an index in path order yields a pre-order traversal with siblings in *path* order, which is creation order. The page needs siblings in score order, changing continuously, cut by a budget across branches. No index order expresses that, so you sort in memory anyway and the path has bought you only the subtree prefix scan.

**Closure table.**
- Rows: one per (ancestor, descendant) pair including self. At average depth 4 that is about 5 rows per comment: 14.6 billion x 5 = **73 billion rows**. At about 50 bytes each including tuple overhead: 3.6 TB of heap, and it needs indexes in both directions, so on the order of **10 TB**, as much as the comments themselves.
- Insert at depth 1,000: 1,001 rows in one transaction, for one reply.
- It makes "all descendants of X" a single index range and "all ancestors" trivial. This workload rarely asks either question of the database.

Both alternatives optimise a query the design has moved into memory, and both give a hostile user a way to make writes expensive.

#### K3. Casting a vote

**Schema.** `vote (user_id, post_id, comment_id, direction)` with primary key `(user_id, post_id, comment_id)`, sharded by `user_id` (section 2). Uniqueness is enforced by the key; "my votes in this thread" is `WHERE user_id = ? AND post_id = ?`, one range on the same index.

**Double-tap, two requests 3 ms apart, no existing row** (PostgreSQL, `READ COMMITTED`):
- T1: `SELECT ... FOR UPDATE` finds nothing (there is no row to lock). `INSERT ... ON CONFLICT DO NOTHING` inserts; T1 holds the new index entry uncommitted.
- T2: `SELECT ... FOR UPDATE` also finds nothing. Its `INSERT ... ON CONFLICT DO NOTHING` **blocks** on T1's uncommitted entry.
- T1 writes the outbox row `(+1, 0)` and commits.
- T2's insert now sees a committed conflict and inserts **zero rows**. The code loops: `SELECT ... FOR UPDATE` now returns `direction = 1`, equal to the requested direction, so it returns "unchanged" with no event.

One vote row, one delta. Without the zero-row check and re-read, T2 would have emitted a second `+1`.

**Flip up to down.** `SELECT ... FOR UPDATE` returns `1` and holds the row lock; `UPDATE` sets `-1`; delta is `upDelta = 0 - 1 = -1`, `downDelta = 1 - 0 = +1`; outbox row; commit. A concurrent request for the same user and comment waits on the row lock and then computes its delta against the committed new state. The delta is always computed against a locked, current old value, which is what makes summing deltas correct.

Retraction (`direction = 0`) keeps the row with `0` rather than deleting it; it avoids the insert race on re-vote and keeps the flow uniform.

**Why target state.** A `PUT` with `direction: 1` is idempotent: a retry after a timeout finds `old == direction` and does nothing. An "upvote" action that toggles would, on retry, retract the vote the first attempt cast. Target state also removes ambiguity between two devices. No idempotency key is needed for votes.

#### K4. The naive counter

Mechanics shared with other topics: 300 updates/s on one row serialise on its row lock; at about 3 ms per transaction the ceiling is about 333/s, so the lock queue grows, waiters hold connections, and the pool empties for every other endpoint (topic 03). Counter design in general is topic 21.

What is specific here:

- **The row is wide and the counter is indexed.** PostgreSQL updates by writing a new row version. A heap-only (HOT) update, which skips index maintenance, is possible only if no indexed column changed and the page has room. `score` is in `(post_id, score)`, so **every vote is a non-HOT update**: a new copy of the entire 0.7 KB comment row (the 500-byte body is stored inline and copied), plus a new entry in **every** index on `comment`, not only the score index.
- **Bloat arithmetic.** One comment at 300 votes/s is 1.08 million dead row versions per hour, about 750 MB of dead heap for a single comment. The megathread as a whole at 2,000 votes/s is 7.2 million dead versions per hour, about 5 GB/hour of heap plus index bloat. Autovacuum has to keep pace, and any long-running transaction or lagging replication slot prevents cleanup entirely, at which point index scans on the thread slow down for everyone.
- **The score index buys nothing** (A6): the read path cannot use it to produce the page.
- **The vote's durability is coupled to the hot row.** If the counter update times out, the vote fails, though recording "user 7 upvoted" has no contention at all.
- On MySQL/InnoDB the row is updated in place with undo records, so heap bloat is replaced by undo/purge lag, but the secondary index on score is still a delete-mark-and-insert per vote.

**Separate and stop indexing.**
- The vote (who voted how) goes to its own table and transaction: no contention, user-sharded.
- Totals go to a narrow `comment_score` table with **no index containing `ups` or `downs`** and a fillfactor that leaves room, so updates are HOT and touch one small page.
- Updates are applied by the aggregator in batches: the hot comment gets one update per batch (a few per second), not 300.
- Drop the score index; sort in memory.

#### K5. Vote events: shape, key, order

**Delta versus state.**

| | Delta (`comment 7001: up +1, down -1`) | State (`user 7 on comment 7001 is now -1`) |
|---|---|---|
| Applying | Add | Must know the user's previous vote to know the effect, so the consumer needs its own copy of the vote table |
| Order | **Irrelevant**: addition is commutative and associative | Per (user, comment) order is essential; a late older event flips the vote back |
| Batching | Sums collapse: a thousand events become one row update | Must be reduced per (user, comment) first |
| Duplicates | **Not idempotent**: a replay double-counts | Idempotent |

**Choose deltas, computed at the source** inside the vote transaction, where the old value is locked (K3). The price is that duplicates must be prevented by the pipeline (K6, K8) rather than absorbed by the operation.

**Flip up, down, up within a second.** Three events: `(+1, 0)`, `(-1, +1)`, `(+1, -1)`. Their sum is `(+1, 0)` in any order. Order does not matter, by construction. (It would under state events, and partitioning by anything other than user would then be unsafe.)

**Partition key.**
- `user_id`: perfectly even, but a batch from one partition touches comments on **every** database shard, so the offset cannot commit atomically with the data, and two aggregator instances update the same comment rows concurrently (K6 deadlock).
- `comment_id`: even, and one comment is always in one partition, but a batch still spans all shards.
- **`post_id`, with the partition chosen to equal the post's logical database shard** (topic count = logical shard count, fixed): every record in a partition belongs to one database shard, so "apply batch and advance offset" is one local transaction. This is the choice.

**The megathread under `post_id`.** Its 2,000 votes/s land on one partition: a textbook hot key (general treatment: topics 03 and 07). It is tolerable here for a specific reason: the consumer's cost is proportional to the number of **distinct comments** in a batch, not the number of events, and a megathread's votes concentrate on a few hundred visible comments. A 2,000-event poll becomes one statement touching a few hundred rows. The design would not tolerate it if the consumer did per-event work (K6) or if another consumer of the same topic made a remote call per record. Monitor lag per partition, not per topic, so one hot partition is visible.

Getting records onto the shard-aligned partition requires controlling partitioning in the relay: a custom producer partitioner on the CDC connector (if the Connect cluster's client-override policy allows it) or a relay that sets the partition explicitly. Never change the partition count of this topic; resharding moves logical shards between clusters, not posts between logical shards.

#### K6. The batching aggregator

**Arithmetic for the failure.** One transaction per event at 3 ms is 1 / 0.003 = **333 events/s** per partition. The megathread's partition receives 2,000/s. Lag grows at 1,667/s: in ten minutes, **one million events**. Adding consumers does not help: it is one partition.

**Redesign** (section 4.4). Per poll: sum deltas by comment in a hash map, apply them in one `UPDATE ... FROM unnest(...)`, and advance the partition's offset row in the same transaction. Cost per batch is one round trip and a few hundred row updates (10–30 ms), so capacity is on the order of 50,000–100,000 events/s per partition.

**Effectively-once without per-event dedup.** The Kafka offset *is* the dedup key. `aggregator_offset.next_offset` commits atomically with the score changes:
- Crash before commit: nothing applied, offset not advanced; the batch is redelivered and applied once.
- Crash after commit, before Kafka's own offset commit: on restart or reassignment the consumer **seeks to the database's offset**, and any redelivered records below it are skipped by the `offset < expected` check.

One row per partition replaces 80 million dedup rows a day.

**Fencing a zombie.** After a rebalance, the old owner may still be mid-batch. Its transaction ends with `UPDATE aggregator_offset ... WHERE next_offset = :expected`. If the new owner has already advanced the row, this matches zero rows, the code throws, and the whole transaction, score update included, rolls back. If the zombie commits first, the new owner's `expected` (read inside its own transaction) already reflects it. Either way each offset range is applied once. Kafka's generation fencing is not relied on at all.

**Settings that shape the batch.** `max.poll.records` caps batch size (2,000). `fetch.min.bytes` with `fetch.max.wait.ms` makes the broker hold a fetch until there is a real batch or 200 ms pass. Trade-off: up to 200 ms of added staleness when traffic is light, in exchange for fewer, fuller transactions. The freshness target is 5 s, so this is cheap. Do not raise `max.poll.records` without bound: the statement's lock footprint and the transaction's duration grow with it.

**Deadlock.** If partitions were keyed by user, instance A's batch might update comments (c1, c2) and instance B's (c2, c1); each takes a row lock the other needs: a deadlock, one victim, a retried batch, repeatedly under load. Here a post maps to exactly one partition, a partition has one owner, so two instances never update the same rows in steady state. The brief overlap during a rebalance is covered by the fencing above and a `lock_timeout`. As defence in depth, bind ids in ascending order; note that `UPDATE ... FROM` does not strictly guarantee lock acquisition order, so if overlap were ever expected you would first lock with `SELECT ... WHERE comment_id = ANY(?) ORDER BY comment_id FOR UPDATE`.

#### K7. Score lag and moving sort orders

**During the six minutes.**
- Votes on other shards keep succeeding: vote rows and outbox rows are on user shards. Users whose *own* vote shard is unaffected see their arrow change immediately.
- Displayed totals and ranking for posts on the failed shard freeze. The client still shows the user's own delta on top of the stale number.
- New comments on those posts fail until failover (their rows live on that shard); reads continue from snapshots and cached windows.
- What must still hold: no acknowledged vote is lost (it is in an outbox and then in Kafka), and none is applied twice when the backlog drains (offset in the database).

**Why catch-up accelerates.** The backlog for the megathread is 6 x 60 x 2,000 = 720,000 events, but they refer to at most the thread's distinct comments, concentrated on a few hundred. Every full 2,000-event poll coalesces to a few hundred row updates, the same cost as a normal batch that carried far fewer events. At 20–40 ms per batch the partition drains at 50,000–100,000 events/s: the backlog clears in roughly ten seconds. Per-event processing would have needed 36 minutes. Batch efficiency rising with lag is the property that makes this pipeline self-stabilising; the opposite shape (cost per event, fixed) is what produces runaway lag.

One caution: the first batches after recovery hold the largest locks and produce a visible jump in ranking. That is acceptable; do not smooth it by slowing catch-up.

**Stable "load more".** Between the first render and the tap, scores moved and siblings reordered. An offset-based cursor ("children 10–20 of parent P under sort best") now returns some comments already shown and skips others. Fix: the stub carries the **explicit ids** of the hidden children as of render time (the same approach as Reddit's public "more children" call, which takes child ids). The expansion fetches exactly those comments, ordered by current score among themselves. Nothing is duplicated or skipped; comments created since then appear on the next full refresh. For very large hidden sets, the stub carries the first N ids and a continuation token pinned to a snapshot version kept for about a minute, falling back to id-based exclusion if the version is gone. The client also de-duplicates by id.

**Alerts.**
- Aggregator lag **per partition, in seconds** (event time to apply time), against the 5 s and 60 s targets.
- Batch duration and rows per batch; fenced-transaction count.
- Delay from score commit to tree-tier application; age of the served window relative to its soft TTL.
- Dead-tuple ratio and HOT-update ratio on `comment_score`.
- Outbox-to-Kafka delay on vote shards (topic 01).

#### K8. [Staff] Duplicates and drift

**Why offsets do not help.** The offset technique deduplicates **redelivery of the same Kafka records**. A connector that restarts from an older source position **produces the same events again as new records with new offsets**. To the aggregator they are indistinguishable from fresh votes, and deltas are not idempotent, so those ten seconds of votes are counted twice. The same happens on a source failover that replays part of the log.

**Defence 1: source-position watermark (exact, cheap, needs plumbing).** Each event carries its origin: `(source shard, commit position in that shard's log)`. For a given source shard there is one connector task producing in log order with an idempotent producer, so within any one topic partition, that shard's events arrive in increasing position. The aggregator keeps, per `(partition, source shard)`, the highest position applied, in the same transaction as the scores, and skips anything at or below it. State is tiny: partitions x source shards rows. Two cautions: the position must be the log position (commit order), not a sequence-generated id, because sequence order is not commit order (topic 01, K2); and exposing the log position in the event depends on the connector and transform configuration, so verify it for your version.

**Defence 2: bounded event-id window (approximate, simple).** Keep recently seen event ids per partition (an in-memory set or filter sized for a few minutes of traffic, optionally persisted). It catches the common restart replay, misses anything older than the window, and loses its memory on restart unless persisted. Reasonable as a first step.

Either way, add the backstop:

**Reconciliation.** Totals and votes live on different shards, so verification runs offline:
1. Vote changes already flow to the analytical store through CDC. A scheduled job computes true `(ups, downs)` per comment for posts active in the last few days.
2. Compare against `comment_score`. A naive comparison races live votes, so compare only comments that are **quiescent** (no score update for, say, 30 minutes) and require the same mismatch on two consecutive runs.
3. **Apply the fix as a delta through the same pipeline**: publish a correction event `(commentId, upDelta = truth - stored, downDelta = ...)` to `vote.deltas`. The aggregator, the single writer of `comment_score`, applies it in order with live votes. Never run `UPDATE comment_score SET ups = :truth` from a side job: it would overwrite deltas applied between the read and the write.
4. Track correction volume as a metric. Non-zero means a pipeline bug to find, not a job to tune.

General drift-repair patterns for counters are in topic 21. Note also that the platform may deliberately perturb displayed scores as an anti-manipulation measure; that is a presentation concern and must not leak into the stored totals that ranking and reconciliation use.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Thread page takes seconds; thousands of tiny queries | Recursive per-node loading (N+1) | `post_id` on every comment; one range scan; link in memory in O(n) |
| `StackOverflowError` or serializer nesting error on one thread | Input depth drives recursion depth | Iterative walk with a stack bounded by display depth; flat list with `depth`; depth cap |
| GC thrash on thread reads | Building an object-per-node tree per request | One immutable primitive-array snapshot per thread, shared by all readers |
| Megathread cache never warm | Invalidate-on-write at thousands of writes/s | Stream-maintained snapshot plus time-based refresh of the rendered window |
| Hundreds of identical rebuilds at expiry | No request collapsing; or collapsing only per pod | Single-flight with `putIfAbsent` and per-caller copies; route rebuilds to the few pods owning the thread |
| Index insert fails on deep reply chains | Materialised path exceeds index row size | Adjacency list; cap depth |
| Vote latency and pool exhaustion on a hot comment; table bloat | `score = score + 1` in the request, counter indexed, wide row | Separate vote, narrow score table with no index on counters, batched updates |
| Lag grows by a million in ten minutes on one partition | One transaction per event on a hot key | Coalesce per comment; one statement and one offset update per poll |
| Double count after consumer rebalance | Offset committed separately from the data | Offset row in the same database transaction; compare-and-set to fence zombies; seek from the database on assignment |
| Double count after connector restart | Deltas replayed as new records | Source-position watermark or id window; reconcile with correction deltas through the same pipeline |
| Duplicated or missing comments on "load more" | Offset cursor over a changing sort | Stub carries explicit child ids |
| Megathread stalls after a deploy | Cold reload of a 100,000-node snapshot on both owners | Serve stale windows; persisted snapshot blobs; staggered restarts with readiness gating |
