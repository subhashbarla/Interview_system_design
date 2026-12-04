# 14 — Solution: File Sync Metadata Service (Dropbox)

Staff-level reference guide for `14-problem-file-sync-metadata.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Shard by namespace. Every commit takes that namespace's row lock, which both serialises writers and allocates journal ids, so per namespace the id order equals the commit order with no gaps — the property that makes a cursor safe. The tree is stored by node id and parent pointer, so a move is one row and one journal entry, and the cycle check runs under the same lock. Conflicts are per-operation results, never exceptions. Blocks are protected by a leak-biased lifecycle: touch before commit, condemn and delete in two phases with a grace period, never delete on a counter reaching zero. Notifications are content-free hints (`namespace, jid`) broadcast through Kafka to event-loop long-poll nodes; the journal is the only source of truth, so a lost or reordered notification costs freshness, not correctness.

Topics owned elsewhere and only referenced here: outbox and CDC (01), idempotency keys (02), lock ordering and hot rows (03), saga recovery and 2PC (04, 08), isolation anomalies and replica staleness (05, 06), virtual-thread pinning (06).

---

## 1. High-level design

```
        Desktop / mobile clients (chunk files into 4 MB blocks, SHA-256)
          |  commit / delta            |  long-poll             | block upload
          v                            v                        v
   +----------------+        +--------------------+      +---------------+
   | API gateway    |        | Notification nodes |      | Block service |
   +-------+--------+        | (event loop,       |      | + blob store  |
           |                 |  250k waiters each)|      +-------+-------+
           v                 +---------^----------+              |
   +----------------------+            | ns.changed              v
   | Metadata service     |            | (ns_id, jid) hints  +---------------+
   | Spring Boot, Java 21 |     +------+-------+             | Block index   |
   | Command handlers     |     |    Kafka     |             | (by hash):    |
   +---+-------------+----+     +------^-------+             | state, touch  |
       |             |                 | CDC of outbox       +-------^-------+
       | touch /     | one local tx    |                             |
       | has-blocks  v                 |                             |
       |      +-----------------------------------+     offline mark job reads
       |      | PostgreSQL, sharded by ns_id      |     head + retained journal
       |      | namespace | node (head) | journal |-----------------+
       |      | commit_request | outbox           |
       |      | primary + replicas per cluster    |
       |      +-----------------------------------+
       +-----------------------------------------------> Block index
```

Dropbox has publicly described a broadly similar shape (a sharded relational "server file journal", a separate block store, and a notification service). The guide uses PostgreSQL; the reasoning carries over to MySQL.

### Write flow (commit)

1. The client chunks changed files, hashes blocks, and sends `commit` with a client-generated `commitId` and a batch of operations.
2. **Before any transaction:** the metadata service asks the block index which hashes exist and **touches** them (refreshes `last_ref_at`, revives condemned blocks). Missing hashes are returned as `NEED_BLOCKS`; the client uploads them and retries the same `commitId`.
3. **One transaction on the namespace's shard:**
   - `SELECT last_jid FROM namespace WHERE ns_id = ? FOR UPDATE` — the writer lock and the id allocator.
   - Look up `commit_request(ns_id, commit_id)`; if present, return the stored result.
   - Apply each operation (Command) against the head: compare base revision, check names and cycles, allocate the next `jid`, append a journal entry, update the `node` row. A conflict produces a result for that operation and no writes.
   - Update `namespace.last_jid`, insert `commit_request`, insert one `outbox` row `(ns_id, last_jid)`.
4. Commit and respond with per-operation results.
5. CDC publishes the outbox row to Kafka topic `ns.changed` (key `ns_id`).

### Read flow (sync)

1. `delta(ns, cursor)`: `SELECT ... FROM journal WHERE ns_id = ? AND jid > ? ORDER BY jid LIMIT 1000` — a primary-key range scan, served from a replica when the replica is far enough ahead (K7).
2. `longpoll(cursor map)`: the notification node registers a waiter, then checks its map of recently changed namespaces; it answers immediately if the device is already behind, otherwise parks until a hint arrives or 90 s (plus jitter) passes.
3. On `changed`, the client calls `delta` for that namespace, applies entries, and long-polls again with the new cursor. On `unchanged`, it long-polls again with the same cursor and makes no database call.

---

## 2. Low-level design

### API contracts

```
POST /v2/namespaces/{nsId}/commits
Body: { "commitId": "<uuid>",
        "ops": [
          { "op": "UPSERT", "nodeId": 0, "parentId": 812, "name": "plan.docx", "baseRev": 0,
            "size": 5242880, "blocks": ["<sha256>", "<sha256>"], "clientMtime": "..." },
          { "op": "MOVE",   "nodeId": 4471, "expectedParentId": 812, "newParentId": 990, "newName": "old" },
          { "op": "DELETE", "nodeId": 5120, "baseRev": 9931 },
          { "op": "RESTORE","nodeId": 5300, "baseRev": 9950, "toRev": 9102 } ] }
200:  { "lastJid": 10007,
        "results": [ { "status": "COMMITTED", "nodeId": 10004, "rev": 10004 },
                     { "status": "COMMITTED", "nodeId": 4471,  "rev": 10005 },
                     { "status": "CONFLICT",  "nodeId": 5120,  "reason": "STALE_REV", "serverRev": 9990 },
                     { "status": "COMMITTED", "nodeId": 5300,  "rev": 10007 } ] }
200:  { "status": "NEED_BLOCKS", "missing": ["<sha256>"] }          # nothing committed
429 / 503 with Retry-After                                           # namespace busy (K2)

GET /v2/namespaces/{nsId}/delta?cursor=10003&limit=1000&minJid=10007
200:  { "entries": [ ... ], "cursor": 10007, "hasMore": false }
409:  { "code": "CURSOR_EXPIRED", "oldestJid": 8800000 }             # K8

GET /v2/longpoll?cursor=<opaque map nsId->jid>
200:  { "changed": [7], "latest": {"7": 10007} }
200:  { "changed": [], "backoffSeconds": 30 }                        # timeout, or drain during deploy
```

Notification event on `ns.changed` (key = `ns_id`): `{ "nsId": 7, "jid": 10007 }`. No file names, no content: it is a hint.

### Schemas (PostgreSQL, per logical shard, sharded by `ns_id`)

```sql
CREATE TABLE namespace (
    ns_id          BIGINT PRIMARY KEY,
    last_jid       BIGINT NOT NULL DEFAULT 0,     -- highest committed journal id; row lock = writer lock
    oldest_jid     BIGINT NOT NULL DEFAULT 0      -- cursors below this are expired (K8)
);

-- Head: current state of every file and folder. Id-based tree: a move touches one row.
CREATE TABLE node (
    ns_id          BIGINT  NOT NULL,
    node_id        BIGINT  NOT NULL,              -- = jid of the entry that created it
    parent_id      BIGINT  NOT NULL,              -- 0 = namespace root
    name           TEXT    NOT NULL,
    name_fold      TEXT    NOT NULL,              -- Unicode-normalised, case-folded
    is_dir         BOOLEAN NOT NULL,
    rev            BIGINT  NOT NULL,              -- jid of the last content change (optimistic check)
    content_id     BYTEA,                         -- hash of the block list; NULL for folders
    size           BIGINT,
    deleted        BOOLEAN NOT NULL DEFAULT false,
    updated_jid    BIGINT  NOT NULL,
    PRIMARY KEY (ns_id, node_id)
);
-- One live child per folded name; also the index for path-component lookup and folder listing.
CREATE UNIQUE INDEX ux_node_sibling ON node (ns_id, parent_id, name_fold) WHERE NOT deleted;

-- Block lists are stored once per distinct content (a 10 GB file is 2,560 hashes = 82 KB).
CREATE TABLE content (
    ns_id          BIGINT NOT NULL,
    content_id     BYTEA  NOT NULL,
    blocks         BYTEA  NOT NULL,               -- concatenated 32-byte hashes
    PRIMARY KEY (ns_id, content_id)
);

-- Journal: append-only, each entry a full snapshot of the node after the change (Memento).
CREATE TABLE journal (
    ns_id          BIGINT      NOT NULL,
    jid            BIGINT      NOT NULL,
    op             VARCHAR(8)  NOT NULL,          -- UPSERT | MOVE | DELETE | RESTORE
    node_id        BIGINT      NOT NULL,
    parent_id      BIGINT      NOT NULL,
    name           TEXT        NOT NULL,
    is_dir         BOOLEAN     NOT NULL,
    content_id     BYTEA,
    size           BIGINT,
    committed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ns_id, jid, committed_at)        -- partition key must be in the key; (ns_id, jid) is
) PARTITION BY RANGE (committed_at);              -- unique anyway because jids come from the locked row
-- Monthly partitions; dropped after the 180-day history window plus margin.
CREATE INDEX ix_journal_node ON journal (ns_id, node_id, jid DESC);    -- version history of one file

CREATE TABLE commit_request (
    ns_id          BIGINT NOT NULL,
    commit_id      UUID   NOT NULL,
    result         JSONB  NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ns_id, commit_id)                -- purged after 7 days
);
-- outbox: as in topic 01 (aggregate_id = ns_id, payload = {nsId, jid}).
```

Block index (separate store, sharded by hash):

```sql
CREATE TABLE block (
    hash          BYTEA PRIMARY KEY,
    size          INT         NOT NULL,
    location      TEXT        NOT NULL,
    state         VARCHAR(10) NOT NULL DEFAULT 'LIVE',      -- LIVE | CONDEMNED
    pinned        BOOLEAN     NOT NULL DEFAULT false,        -- well-known blocks: never collected
    last_ref_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    condemned_at  TIMESTAMPTZ
);
CREATE INDEX ix_block_condemned ON block (condemned_at) WHERE state = 'CONDEMNED';
```

### Key classes: Command and Memento

```java
/** Command: one journal operation. It decides and records; it never throws for a business conflict. */
public sealed interface JournalOp permits Upsert, Move, Delete, Restore {
    OpResult applyTo(NamespaceHead head);
}

public record Move(long nodeId, long expectedParentId, long newParentId, String newName) implements JournalOp {
    @Override
    public OpResult applyTo(NamespaceHead head) {
        Node n = head.find(nodeId);
        if (n == null || n.deleted())              return OpResult.conflict(nodeId, Reason.NOT_FOUND);
        if (n.parentId() != expectedParentId)      return OpResult.conflict(nodeId, Reason.ALREADY_MOVED);
        Node dest = newParentId == 0 ? Node.ROOT : head.find(newParentId);
        if (dest == null || dest.deleted() || !dest.isDir())
                                                   return OpResult.conflict(nodeId, Reason.BAD_DESTINATION);
        if (head.isSelfOrAncestor(nodeId, newParentId))          // walk parent pointers from the destination
                                                   return OpResult.conflict(nodeId, Reason.WOULD_CREATE_CYCLE);
        if (head.liveChild(newParentId, Names.fold(newName)) != null)
                                                   return OpResult.conflict(nodeId, Reason.NAME_TAKEN);
        long jid = head.nextJid();
        Node moved = n.movedTo(newParentId, newName, jid);       // rev (content) is unchanged
        head.put(moved);
        head.append(JournalEntry.snapshot(jid, "MOVE", moved));  // Memento: full state after the change
        return OpResult.committed(nodeId, n.rev(), jid);
    }
}

public record Restore(long nodeId, long baseRev, long toRev) implements JournalOp {
    @Override
    public OpResult applyTo(NamespaceHead head) {
        Node n = head.find(nodeId);
        if (n == null)                 return OpResult.conflict(nodeId, Reason.NOT_FOUND);
        if (n.rev() != baseRev)        return OpResult.conflict(nodeId, Reason.STALE_REV, n.rev());
        JournalEntry old = head.version(nodeId, toRev);          // memento from the retained journal
        if (old == null)               return OpResult.conflict(nodeId, Reason.VERSION_EXPIRED);
        long jid = head.nextJid();
        Node restored = n.withContent(old.contentId(), old.size(), jid).undeleted();
        head.put(restored);
        head.append(JournalEntry.snapshot(jid, "RESTORE", restored));   // history is appended to, never rewritten
        return OpResult.committed(nodeId, jid, jid);
    }
}

/** Unit of work over one namespace inside the commit transaction. Reads go to the node table; writes are buffered. */
public interface NamespaceHead {
    Node find(long nodeId);
    Node liveChild(long parentId, String nameFold);
    boolean isSelfOrAncestor(long candidateAncestor, long startNodeId);   // bounded walk; depth limit 512
    JournalEntry version(long nodeId, long rev);
    long nextJid();                                                       // lastJid + 1, in memory, under the lock
    void put(Node node);
    void append(JournalEntry entry);
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Metadata store | PostgreSQL, 4,096 logical shards by `ns_id` on roughly 400 clusters | Multi-row ACID per namespace (head + journal + idempotency + outbox); ordered primary-key range scans for `delta` | **Cassandra / DynamoDB**: no cheap per-namespace serialisation with a gap-free counter and multi-row atomicity; conditional writes per row do not give an ordered journal. **Spanner-class store**: a serious alternative that removes manual sharding and gives cross-shard transactions (useful for A7); rejected on cost and per-write latency at this volume, and worth saying so |
| Ordering | Per-namespace counter under a row lock | Id order = commit order, gap-free (K1) | **Sequence / timestamp**: gaps visible to readers. **Global total order**: unnecessary coupling; namespaces are independent |
| Tree model | Node id + parent pointer | O(1) move and rename (K4) | **Path-keyed rows**: rename rewrites every descendant |
| Block lifecycle | Touch-before-commit, offline mark, two-phase delete | Never delete a referenced block (K6) | **Synchronous reference counts**: a dual write whose failure mode is data loss, plus hot rows |
| Change stream | Kafka `ns.changed`, fed by outbox CDC | Durable, replayable hints; lets a restarted node seek back in time | **Redis pub/sub**: no replay, so a restart loses hints. **Direct RPC from metadata to notification nodes**: needs a subscription registry (A6) |
| Long-poll tier | Spring WebFlux on Reactor Netty, hashed wheel timer | Hundreds of thousands of idle connections per node at a few KB each | **Blocking servlet threads**: one thread per device (J1). **WebSocket**: fine technically; long-poll passes more proxies and needs no session state. Either works |
| Collector (notification nodes) | Generational ZGC | Mid-lived objects without long pauses (J7) | **G1 defaults**: constant promotion and mixed collections |
| Commit path data access | `JdbcClient` batch statements | Thousands of rows per transaction without a persistence context | **JPA entities per entry**: dirty-checking and memory cost for no benefit on an append path (bulk-write pitfalls are topic 09) |

---

## 4. Production code and configuration

### 4.1 The commit transaction

```java
@Service
public class CommitService {                                   // not transactional
    private final BlockIndexClient blocks;                     // timeouts + circuit breaker
    private final CommitExecutor executor;                     // separate bean: proxy applies (topic 01, J2)
    private final NamespaceGate gate;                          // per-namespace admission, see K2

    public CommitResponse commit(long nsId, UUID commitId, List<JournalOp> ops) {
        // 1. Outside any transaction: verify and TOUCH blocks. Touch-before-commit is what makes GC safe.
        Set<Hash> missing = blocks.touchAndReportMissing(Ops.referencedBlocks(ops));
        if (!missing.isEmpty()) return CommitResponse.needBlocks(missing);

        // 2. Bounded queue per namespace BEFORE a pooled connection is taken.
        try (var permit = gate.enter(nsId, Duration.ofMillis(300))) {     // throws NamespaceBusyException -> 429
            return executor.commit(nsId, commitId, ops);
        }
    }
}

@Component
class CommitExecutor {
    private final JdbcClient jdbc;
    private final NamespaceHeads heads;
    private final ResultCodec codec;

    @Transactional(timeout = 5)
    public CommitResponse commit(long nsId, UUID commitId, List<JournalOp> ops) {
        // Writer lock + id allocator. Every later jid belongs to a transaction that commits after this one.
        long lastJid = jdbc.sql("SELECT last_jid FROM namespace WHERE ns_id = :ns FOR UPDATE")
                           .param("ns", nsId).query(Long.class).single();

        // Idempotency: safe as check-then-insert because we hold the namespace lock.
        Optional<String> prior = jdbc.sql(
                "SELECT result::text FROM commit_request WHERE ns_id = :ns AND commit_id = :c")
                .param("ns", nsId).param("c", commitId).query(String.class).optional();
        if (prior.isPresent()) return codec.decode(prior.get());

        NamespaceHead head = heads.open(nsId, lastJid);
        List<OpResult> results = new ArrayList<>(ops.size());
        for (JournalOp op : ops) results.add(op.applyTo(head));     // conflicts are results; nothing thrown

        long newLastJid = heads.flush(head);                        // batched INSERT journal/content, UPSERT node
        CommitResponse response = CommitResponse.of(newLastJid, results);

        jdbc.sql("INSERT INTO commit_request (ns_id, commit_id, result) VALUES (:ns, :c, :r::jsonb)")
            .param("ns", nsId).param("c", commitId).param("r", codec.encode(response)).update();

        if (newLastJid > lastJid) {
            jdbc.sql("UPDATE namespace SET last_jid = :j WHERE ns_id = :ns")
                .param("j", newLastJid).param("ns", nsId).update();
            jdbc.sql("""
                INSERT INTO outbox (id, aggregate_type, aggregate_id, aggregate_version, type, payload)
                VALUES (gen_random_uuid(), 'ns', :ns, :j, 'NamespaceChanged',
                        jsonb_build_object('nsId', :nsNum, 'jid', :j))
                """).param("ns", Long.toString(nsId)).param("nsNum", nsId).param("j", newLastJid).update();
        }
        return response;
    }
}
```

Session settings on the metadata pool (same mechanism as topic 01, section 4.2): `lock_timeout=500ms`, `statement_timeout=4s`, `idle_in_transaction_session_timeout=10s`; Hikari `connection-timeout: 1000`.

### 4.2 Long-poll endpoint and waiter registry

```java
@RestController
class LongPollController {
    private final WaiterRegistry registry;
    private final RecentChanges recent;                         // nsId -> highest jid seen in the last 10 min
    private final HashedWheelTimer wheel = new HashedWheelTimer(100, TimeUnit.MILLISECONDS, 1024);
    private final CursorCodec cursors;
    private final DrainState drain;

    @GetMapping("/v2/longpoll")
    Mono<LongPollResponse> longpoll(@RequestParam String cursor) {
        if (drain.active()) return Mono.just(LongPollResponse.unchanged(drain.backoffSeconds()));

        Waiter w = new Waiter(cursors.decode(cursor));          // two long[]: nsIds and jids; request not retained

        registry.register(w);                                   // 1. register FIRST
        recent.firstBehind(w).ifPresent(w::complete);           // 2. THEN check: no lost wake-up window

        long timeoutMs = 90_000 + ThreadLocalRandom.current().nextLong(15_000);     // jitter de-synchronises herds
        Timeout timeout = wheel.newTimeout(t -> w.complete(LongPollResponse.unchanged(0)),
                                           timeoutMs, TimeUnit.MILLISECONDS);

        return w.mono().doFinally(signal -> {                   // completion, error, AND cancel (client went away)
            timeout.cancel();
            registry.deregister(w);
        });
    }
}

final class Waiter {
    private final long[] nsIds, jids;
    private final Sinks.One<LongPollResponse> sink = Sinks.one();
    private final AtomicBoolean done = new AtomicBoolean();

    Waiter(CursorMap c) { this.nsIds = c.nsIds(); this.jids = c.jids(); }
    long[] nsIds() { return nsIds; }
    long cursorFor(long nsId) { int i = Arrays.binarySearch(nsIds, nsId); return i < 0 ? Long.MAX_VALUE : jids[i]; }
    void complete(LongPollResponse r) { if (done.compareAndSet(false, true)) sink.tryEmitValue(r); }
    Mono<LongPollResponse> mono() { return sink.asMono(); }
}

@Component
final class WaiterRegistry {
    private final ConcurrentHashMap<Long, Set<Waiter>> byNs = new ConcurrentHashMap<>();

    void register(Waiter w) {
        for (long ns : w.nsIds())
            byNs.compute(ns, (k, set) -> {                       // add INSIDE compute: atomic with removal below
                if (set == null) set = ConcurrentHashMap.newKeySet();
                set.add(w);
                return set;
            });
    }

    void deregister(Waiter w) {
        for (long ns : w.nsIds())
            byNs.computeIfPresent(ns, (k, set) -> { set.remove(w); return set.isEmpty() ? null : set; });
    }

    void onChange(long nsId, long jid) {
        Set<Waiter> set = byNs.get(nsId);
        if (set == null) return;
        for (Waiter w : set)
            if (w.cursorFor(nsId) < jid) w.complete(LongPollResponse.changed(nsId, jid));
        // No removal here: completion triggers doFinally -> deregister, the single removal path.
    }
}
```

### 4.3 Broadcast consumer: no group, seek back on start

```java
@Component
class ChangeStream implements SmartLifecycle {
    private final KafkaConsumer<Long, NamespaceChanged> consumer;       // no group.id; enable.auto.commit=false
    private final WaiterRegistry registry;
    private final RecentChanges recent;
    private volatile boolean running;

    @Override public void start() {
        running = true;
        Thread.ofPlatform().name("ns-changed").start(this::run);
    }

    private void run() {
        List<TopicPartition> parts = consumer.partitionsFor("ns.changed").stream()
                .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
        consumer.assign(parts);                                         // every node reads every partition

        long since = System.currentTimeMillis() - Duration.ofMinutes(5).toMillis();
        Map<TopicPartition, Long> query = parts.stream().collect(Collectors.toMap(p -> p, p -> since));
        consumer.offsetsForTimes(query).forEach((tp, off) -> {          // pre-fill what we missed while down
            if (off != null) consumer.seek(tp, off.offset()); else consumer.seekToEnd(List.of(tp));
        });

        while (running) {
            for (ConsumerRecord<Long, NamespaceChanged> r : consumer.poll(Duration.ofMillis(200))) {
                long ns = r.value().nsId(), jid = r.value().jid();
                recent.raise(ns, jid);                                  // keeps max(jid): order-insensitive
                registry.onChange(ns, jid);
            }
        }
        consumer.close();
    }
    // stop(), isRunning() omitted. Readiness is reported only after the consumer has caught up to "now".
}

@Component
class RecentChanges {
    private final Cache<Long, Long> latest = Caffeine.newBuilder()
            .maximumSize(8_000_000).expireAfterWrite(Duration.ofMinutes(10)).build();

    void raise(long ns, long jid) { latest.asMap().merge(ns, jid, Math::max); }

    Optional<LongPollResponse> firstBehind(Waiter w) {
        for (long ns : w.nsIds()) {
            Long jid = latest.getIfPresent(ns);
            if (jid != null && jid > w.cursorFor(ns)) return Optional.of(LongPollResponse.changed(ns, jid));
        }
        return Optional.empty();
    }
}
```

### 4.4 Block lifecycle SQL

```sql
-- Commit path, BEFORE the journal transaction. Returns the hashes that exist; the rest are NEED_BLOCKS.
-- The time predicate caps writes to one per block per day, so popular blocks are not hot rows.
UPDATE block SET last_ref_at = now(), state = 'LIVE', condemned_at = NULL
 WHERE hash = ANY(:hashes) AND NOT pinned
   AND (state <> 'LIVE' OR last_ref_at < now() - interval '1 day');
SELECT hash FROM block WHERE hash = ANY(:hashes);

-- Phase 1 (sweeper): condemn blocks the offline mark job found unreferenced AND nobody touched recently.
UPDATE block SET state = 'CONDEMNED', condemned_at = now()
 WHERE hash = ANY(:unreferenced_from_mark_job)
   AND state = 'LIVE' AND NOT pinned AND last_ref_at < :mark_snapshot_time - interval '7 days';

-- Phase 2, at least 7 days later: delete only if still condemned. A touch in between has flipped it back.
DELETE FROM block
 WHERE hash = :hash AND state = 'CONDEMNED' AND condemned_at < now() - interval '7 days'
RETURNING location;      -- only now is the blob itself removed
```

### 4.5 Operational settings for the notification tier

```
JVM:     -XX:+UseZGC -XX:+ZGenerational -Xms8g -Xmx8g
         (generational mode is the default from JDK 23; the flag is needed on 21)
OS:      open-file limit above the connection target (for example 400k for 250k connections);
         size the load balancer's idle timeout above 105 s (90 s + jitter)
Kafka:   enable.auto.commit=false, no group.id, fetch.max.wait.ms=100
Deploy:  one node (or a few) at a time; drain over 5 minutes before shutdown (J4)
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Shard key

| Key | Commit | Delta | Verdict |
|---|---|---|---|
| `user_id` | A change in a 300-member shared folder must be written into 300 users' journals on up to 300 shards: fan-out on write, not atomic | One shard per user | Rejected: the write is distributed and members can disagree about the folder's contents |
| Hash of path | Files of one folder scatter across shards; a rename changes the key | No ordered per-tree history exists anywhere | Rejected |
| `namespace_id` | One shard, one lock, one journal, regardless of member count | One primary-key range scan | Chosen |

A shared folder is stored once. Each member's root namespace contains a **mount** entry pointing at it. A user's tree is therefore the union of their root plus up to 40 mounted namespaces, potentially on 41 shards. The cursor is a map `{nsId -> jid}`; the client (or the gateway) runs `delta` per namespace in parallel, and each is independent. Mounting and unmounting are ordinary journal entries in the user's root namespace, so membership changes are themselves ordered and synced.

#### A2. Skewed namespaces

Peak load is 10,000 commit transactions per second. Storage is head 100 TB + 180 days of journal (1.2B x 400 B x 180 = about 86 TB) + indexes, roughly 280 TB. At a target of well under 1 TB per cluster (so that backup, restore, and replica rebuild take hours, not days) that is about 400 clusters, or **25 transactions per second each**. Shard count is driven by **storage and operability**, not QPS — and by skew.

For the 50-million-entry, 20,000-member namespace, in the order things break:

1. **The single-writer lock** (K2): throughput for that namespace is 1 / transaction time.
2. **Wake-up herd**: one commit wakes every member's devices (perhaps 30,000), and they all call `delta` with nearly the same cursor against one shard. Mitigate by adding per-waiter delay proportional to audience size (spread over 1–2 s) and caching the `delta` page keyed by `(ns, fromJid)` — the responses are identical.
3. **Initial sync** of 50 million entries: paginated listing with a resumable cursor (K8), plus selective sync on the client.
4. **Shard imbalance**: move the namespace to a dedicated cluster (online shard-move mechanics are topic 31).
5. Product-level: encourage nested shared folders, each its own namespace, so the lock and the journal are split.

#### A3. Single points of failure

| Component | When it fails | Correctness or freshness |
|---|---|---|
| Metadata pod | Nothing; stateless. In-flight commits are retried with the same `commitId` | Neither |
| Shard primary | Commits for its namespaces stop until failover; delta continues from replicas | Availability; no loss if the promoted replica was synchronous |
| Namespace row lock | Not a failure, but a per-namespace throughput cap; a stuck transaction blocks one namespace until `idle_in_transaction_session_timeout` | Availability of one namespace |
| Block index | Commits that reference blocks fail (cannot touch); folder-only operations continue | Availability. Failing **closed** here is deliberate: committing without a touch risks data loss |
| CDC / outbox | Commits succeed, hints stop; devices sync late. WAL retention risk as in topic 01, A4 | Freshness only |
| Kafka | Same as above | Freshness only |
| Notification node | Its 250,000 devices reconnect elsewhere (J4) | Freshness only |
| Mount/membership store | Users cannot resolve which namespaces to sync | Availability |

The design goal visible in the table: everything on the notification path degrades freshness; only the metadata shard and the block index can affect correctness, and both fail closed.

#### A4. Consistency versus availability

| Data | Guarantee | Reason |
|---|---|---|
| Journal append | Linearizable per namespace | Cursors and conflict detection depend on a single order |
| Delta read | **Prefix-consistent**, possibly stale | A stale prefix just means "you will get the rest next time" |
| Notification | Best effort | A hint; the cursor recovers everything |
| Block existence + touch | Consistent, fail closed | The other side of the trade is data loss |
| "Latest jid" in notification nodes | Stale, monotonic (max) | Only used to decide whether to wake a device |

A replica 2 seconds behind is **not** a correctness problem: replicas apply changes in commit order, commits per namespace are in `jid` order, so a replica always exposes a gap-free prefix. The device gets entries up to, say, 103 and a cursor of 103. It would become a correctness problem under exactly one condition: if a reader could see entry `n+1` without entry `n`. That happens with sequence-allocated ids (K1) or with any scheme that lets a later id commit first. It can become a *liveness* problem (the loop in K7), which is fixed separately.

#### A5. Latency versus throughput

- One commit per file: 100,000 transactions, each acquiring the lock, fsyncing, and emitting a notification. Serialised at about 8 ms each: **800 seconds**, and every member device is woken 100,000 times.
- Batches of 1,000: 100 transactions of about 60 ms: **6 seconds** of lock time, 100 notifications.

What you give up: each batch holds the namespace lock for 60 ms instead of 8 ms, so other writers wait longer; an infrastructure failure retries a larger unit; the first file appears on other devices later. Cap the batch (1,000 operations or 1 MB) and let the server shrink the cap for busy namespaces.

**Partial results.** A conflict on operation 417 is a per-operation result: 999 commit, one comes back `CONFLICT` with the server's revision, and the client resolves that one (K5). Only infrastructure errors (deadlock, timeout) roll back the batch, and the retry is safe because of `commitId`. If a client truly needs all-or-nothing for a group of operations (an application bundle), expose an explicit `atomic: true` flag rather than making it the default.

#### A6. Notification routing

**(a) Subscription registry** (`namespace -> nodes`): every long-poll registers interest in about 41 namespaces. At 1.1 million long-polls per second that is around 45 million registry writes per second, or, if registrations are kept across polls, 100M x 41 = about 4 billion live entries with constant churn as devices reconnect. The registry becomes the largest and most write-heavy store in the system, and a stale entry is a lost notification.

**(b) Broadcast and filter**: every node consumes all of `ns.changed`. At 10,000 hints/s and roughly 60 bytes per record, that is 0.6 MB/s and 10,000 hash lookups per second per node — trivial. Across 400 nodes, broker egress is about 240 MB/s, which is real but ordinary for a Kafka cluster (and can be served from follower replicas where the deployment supports it).

Choose **(b)**. State lives only in the node that holds the connection, so there is nothing to go stale. Hints are tiny because they carry no content. If the node count or hint rate grew tenfold, introduce a relay tier (a few consumers that push to nodes over persistent connections, pre-filtered by a coarse Bloom filter per node) before considering a registry.

#### A7. [Staff] Cross-namespace move

Block data does not move; blocks are addressed by hash and the destination entries reference the same hashes. The problem is purely two journals on two shards.

**Rejected: two-phase commit across the shards.** It would hold both namespace locks for the minutes it takes to write 2 million entries, and a coordinator failure blocks both namespaces (see topics 04 and 08).

**Chosen: a saga driven by a durable move-intent record, roll-forward only.**

1. **Begin** (transaction on source namespace X): insert `move_intent(id, src_ns, src_node, dst_ns, dst_parent, state='COPYING')`, mark the source subtree root **frozen** (commits under it return a retryable "folder is being moved"), write an outbox row to start the worker.
2. **Copy** (worker): walk the source subtree breadth-first and commit to destination Y in batches of 1,000 entries, using `commitId = hash(intent_id, batch_no)` so a crashed worker re-running a batch is a no-op. 2,000 batches at about 60 ms each is two minutes of Y's lock time, interleaved with other writers. Each batch touches its blocks first, as any commit does. Progress (`last_batch`) is stored on the intent.
3. **Finish** (transaction on X): delete the source root — one tombstone entry; with an id-based tree, descendants are unreachable and are cleaned lazily — and set the intent to `DONE`.

**Observable states.** Devices following Y see the folder fill up over two minutes, like any large upload. Devices following X see the folder unchanged (and read-only) until it disappears. So for a while the content is visible **in both places; it is never visible in neither**. Duplication is the anomaly to choose: it is confusing for minutes, while "neither" looks like data loss and may trigger local deletions on devices.

**Crash recovery.** A sweeper finds intents not `DONE` and resumes from `last_batch`. Cancellation is also roll-forward: delete the partial copy in Y, unfreeze X. A device that has both copies does not re-download: the destination entries reference block hashes it already holds.

**Loose ends to name.** Version history of the moved files stays in X's journal (restorable from there for 180 days) unless you copy history too. Quota moves from the user to the team at step 3. Sharing permissions are re-evaluated against Y.

### Java, Spring Boot, and concurrency

#### J1. Thread-per-connection long-poll

- **Capacity:** 200 threads means **200 parked devices per pod**. Tomcat accepts further connections (up to its connection limit) but they wait for a thread for up to 90 seconds and time out at the client or the load balancer. The pod was meant to hold 250,000.
- **Query rate:** each parked device polls the database once a second: 100 million devices = **100 million queries per second**, against a write rate of 10,000 commits per second. The polling load is four orders of magnitude larger than the useful work.
- **250,000 platform threads:** the default thread stack reservation is typically 1 MB, so 250 GB of address space per pod; even if only around 100 KB per stack is actually committed that is 25 GB, plus scheduler and context-switch cost, plus every thread is a GC root. At fleet scale (100 million devices) it is 100 TB of stack reservation. Not viable.

**Options on Java 21**, with rough per-connection costs (estimates; measure them):

| Option | Cost per parked connection | Notes |
|---|---|---|
| WebFlux on Reactor Netty (chosen) | A few KB: channel, small handler state, the waiter | Event loop must never block; everything on the path is non-blocking |
| Servlet async (`DeferredResult`) on Tomcat NIO | Tens of KB: the connector keeps request/response objects and buffers for the parked request | Smallest code change from MVC; needs the connection limit raised |
| Virtual threads (`spring.threads.virtual.enabled=true`, Boot 3.2+), parking on a condition | A parked virtual thread's stack lives on the heap, a few KB for a shallow stack, plus the same servlet objects as above | Simplest code. Watch pinning on JDK 21–23 (topic 06) |

All three remove the polling: the request parks until a hint arrives. None is correct without the registry discipline in J2.

#### J2. The waiter registry

**Leak.** A waiter is added to the set and removed only if `onChange` later empties the set. On **timeout** (the common case: most namespaces do not change in any given 90 seconds) and on **client disconnect**, the `Mono` terminates but the waiter stays in the set forever. Worse, `onChange` completes waiters without removing them, so `set.isEmpty()` is never true after `forEach`: sets only grow. Each leaked waiter also pins its `Mono` machinery. At about 2,800 registrations per second per node, the heap fills in days.

**Lost wake-up.** The code checks `latest.jid(nsId) > cursor`, *then* registers:

1. Request thread reads latest = 103; the device's cursor is 103; decides to park.
2. Kafka thread processes "jid 104": updates latest, calls `onChange` — the set does not contain the waiter yet.
3. Request thread adds the waiter.

The device sleeps for 90 seconds on a change that already happened, and after the timeout it parks again unless something re-checks. Fix: **register first, then check**. If the change lands between the two steps, either `onChange` sees the waiter or the check sees the new `jid`; a waiter may be completed twice, which the `compareAndSet` guard makes harmless.

**Add/remove race.** `computeIfAbsent(...).add(w)` performs the `add` outside the map's atomic section. Thread A obtains set S; thread B finds S empty and removes it from the map; A adds its waiter to S, which is no longer reachable. That waiter is never woken. Fix: mutate the set **inside** `compute` / `computeIfPresent`, which hold the bin lock for that key, so add-and-publish and remove-if-empty are mutually atomic.

**Rewrite:** section 4.2. One removal path (`doFinally`, which runs on completion, error, and cancellation), registration inside `compute`, register-then-check, an idempotent `complete`, and `onChange` filtering by each waiter's own cursor.

#### J3. Half a million timers

`ScheduledThreadPoolExecutor` keeps tasks in a **binary heap** ordered by trigger time: scheduling is O(log n) with a lock on the queue; with 250,000 entries that is about 18 comparisons per operation and a contended lock on a hot path. By default a **cancelled task stays in the heap until its delay expires** (`setRemoveOnCancelPolicy(false)`), still referencing its runnable and, through it, the waiter. For waiters on active namespaces that complete after a few seconds and re-register, the heap fills with dead entries that retain memory for the remainder of their 90 seconds. Setting `setRemoveOnCancelPolicy(true)` removes them eagerly, at O(log n) per cancel under the same lock.

A **hashed wheel timer** is an array of buckets (say 1,024) advanced by a single thread every tick (say 100 ms). Scheduling drops the timeout into bucket `(now + delay) / tick mod size`: O(1), essentially lock-free. Cancelling marks it; the worker unlinks it on a later tick: O(1). Each tick the worker fires the due entries in one bucket. The cost is precision: timeouts fire up to one tick late, and the tick thread must not be blocked by slow callbacks. A long-poll timeout that fires at 90.1 s instead of 90.0 s is irrelevant, which is why this workload (very many timers, coarse deadlines, frequent cancellation) is the textbook fit.

(Using the framework's own timeout operator is also legitimate; check which scheduler backs it in your version and whether cancelled timeouts are removed eagerly before relying on it at this scale.)

#### J4. Reconnect storm

**The chain.** A restarting node drops 250,000 connections at once. A naive client reacts to a broken long-poll by reconnecting immediately and, not knowing what it missed, calling `delta` for each of its namespaces before parking again. One node restart is 250,000 devices x up to 41 namespaces: millions of `delta` queries within seconds, against a normal fleet-wide peak of 150,000 per second. Roll ten nodes at a time and it is ten times that, plus TLS handshakes on the load balancers. The databases page; the notification tier looks healthy.

**Server side.**
- **Drain, do not drop.** Before shutdown the node stops accepting new long-polls (it answers `unchanged` with a `backoffSeconds`) and completes parked waiters gradually over five minutes: 250,000 / 300 s = about 830 per second, which other nodes absorb easily.
- Roll one node, or a small fixed number, at a time; never a percentage of a 400-node fleet.
- Timeout jitter (90–105 s) so that connections which arrived together do not expire together.

**Client side.**
- After `unchanged`, or a dropped connection, **long-poll again with the same cursor**; do not call `delta`. The new node's register-then-check tells the device if it is behind. `delta` is called only after `changed`.
- Exponential backoff with full jitter on connection errors; honour `backoffSeconds`.

**The restarted node's amnesia.** Its map of recent changes is empty, so register-then-check would find nothing even if the device missed a change during the reconnect. Two layers: the node **seeks its Kafka consumer back five minutes** at start (section 4.3) and reports ready only once caught up, so its map covers the gap; and clients perform an unconditional safety `delta` on a long, jittered period (hourly: 100M / 3,600 s = about 28,000 cheap empty range scans per second) to bound the damage of anything unforeseen.

#### J5. Command and Memento

**Command.** Each operation is an object that knows how to validate itself against the current head and what to record (section 2). The commit executor is a loop over commands; adding an operation type (say `SetAttribute`) is a new record, not an edit to a large method. The same objects are what the client batches, what the idempotency record stores, and what a replay tool feeds back in.

**Conflicts as results.** In a batch, an exception either aborts the other 999 operations or needs savepoints. More fundamentally, a stale base revision is an expected outcome of offline editing, to be reported per operation with the data the client needs to resolve it (`serverRev`). Exceptions are reserved for things the client cannot resolve: lock timeout, deadlock, invalid request.

**Memento.** Every journal entry stores the **full state of the node after the change** (parent, name, content id, size), not a diff. That entry is the memento: an externalised snapshot from which the node can be restored without knowing how it got there. Restoring "three weeks ago" reads the entry with `rev = toRev` via `ix_journal_node` and **appends a new entry** that copies its content id. History is never rewritten: a restore is itself undoable, devices learn about it through the ordinary `delta` stream, and cursors stay valid. The requirement on the block store: blocks referenced by any entry inside the 180-day window must still exist, so the mark phase of garbage collection (K6) treats retained journal entries as references, and `Restore` touches the blocks before committing like any other commit.

**Replay.** The `node` table is a projection of the journal plus the last compaction snapshot. Replaying commands rebuilds it — useful for verifying head against journal (a consistency checker that samples namespaces nightly), for repairing a namespace after a bug in one command type, and for building new read models (search, activity feed). It only works within the retained window unless you also keep periodic head snapshots.

#### J6. The commit transaction

**What is wrong:**
- Up to 1,000 HTTP calls **inside** a transaction, while holding a pooled connection and the namespace writer lock. One slow block-index call stalls every writer of that namespace and drains the pool (topic 01, J1).
- 1,000 sequential remote calls where one batched call would do.
- 1,000 to 3,000 managed JPA entities in one persistence context: dirty-checking cost on every flush, memory, and row-at-a-time inserts unless batching is configured (topic 09).
- If any step throws, the whole batch rolls back, including operations that had no problem.

**Design:**

| Phase | What happens | Holds |
|---|---|---|
| Before | Validate the request; one batched block-index call that touches and reports missing hashes; return `NEED_BLOCKS` if any; acquire the per-namespace permit | Nothing in the database |
| Inside (single-digit to tens of ms) | Lock the namespace row, idempotency lookup, run commands in memory against rows fetched in bulk, batched inserts/upserts, update `last_jid`, write `commit_request` and outbox | One connection, the namespace lock |
| After | Respond. Notification is CDC's job; there is no after-commit publish to lose | Nothing |

The block check is a remote call outside the transaction, so it can be stale by the time of commit. That is safe **because it is a touch, not just a read** (K6): the touch guarantees the block cannot be deleted for at least the grace period.

**Lost response.** The first attempt committed: the file is at revision 10,004. The retry carries the same operation with the old `baseRev`. Without protection the server sees a stale base revision and returns `CONFLICT`; the client dutifully creates "plan (conflicted copy).docx". The user sees a duplicate of a file they edited once, on one device — the classic spurious-conflict bug. Fix: the client sends the same `commitId` on retry; the server finds the stored result under the namespace lock and returns it verbatim. (Idempotency-key design in general is topic 02.)

#### J7. [Staff] Garbage collection on a long-poll node

**Why the generational assumption fails.** Generational collectors bet that most objects die young (cheap, because a young collection only copies survivors) and the rest live long. A waiter lives **up to 90 seconds**: far longer than the interval between young collections, far shorter than "forever". It survives several young collections (being copied each time), ages past the tenuring threshold, is promoted, and then dies in the old generation. The old generation therefore fills with garbage at nearly the allocation rate, triggering concurrent marking and mixed collections continuously.

**Estimate.** Per waiter in the naive design: the retained request and headers (several KB), a boxed cursor map for 41 namespaces (about 3 KB), 41 set entries (about 2 KB), sink, timeout and closures (about 1 KB): roughly **10 KB**. Steady state: 250,000 x 10 KB = **2.5 GB** live. Churn: 250,000 / 90 s = about 2,800 new waiters per second x 10 KB = **28 MB/s**, almost all of which is promoted: about 1.7 GB of old-generation garbage per minute on an 8 GB heap.

**Remedies:**
1. **Object design.** Decode the cursor into two `long[]` and drop the request; keep no per-waiter boxed maps. That brings a waiter to around 2 KB and the churn to about 6 MB/s. Fewer, larger, pointer-free objects are also cheaper to mark.
2. **Collector tuning (G1).** A larger young generation and tenuring threshold so more waiters die before promotion. The trade is honest: now each young collection copies a large live set, so young pauses grow. This is a mitigation, not a cure.
3. **Collector choice.** Generational ZGC collects both generations concurrently, with pause times that do not grow with the live set, at the cost of some CPU and extra heap headroom. For a service whose job is holding mid-lived objects, it is the natural choice.

Also extend timeouts where the network path allows (a 5-minute long-poll cuts churn by more than three), and verify with allocation profiling (JFR) rather than guessing.

### Database, transactions, and Kafka

#### K1. Journal ids from a sequence

A sequence hands out ids at **insert** time; rows become visible at **commit** time. Transaction A takes 101 and is slow; B takes 102 and commits. A reader sees 102 without 101, and the device moves its cursor to 102. When 101 commits it is below the cursor and is never returned.

- **What is lost:** whatever 101 was — a new file, an edit, a delete. The device never finds out, unless that node changes again or the device does a full resync. If 101 created a file, the device does not have it; if 101 deleted one, the device keeps it and may later "edit" a deleted file. This is silent divergence, the worst failure this system can have.
- **Timestamps:** identical flaw (assigned before commit), plus clock skew between writers and ties at equal timestamps, where `>` skips entries and `>=` repeats them.
- (The outbox-relay version of this race is in topic 01, K2; here it reaches end-user devices.)

**Design.** Keep `last_jid` on the namespace row and lock it first: `SELECT last_jid ... FOR UPDATE`. A second commit to the same namespace blocks until the first commits or rolls back. Therefore every later `jid` belongs to a transaction that commits later; and a rollback also rolls back the counter, so there are **no gaps**. Different namespaces do not interact.

**Cost.** One writer at a time per namespace: throughput is capped at 1 / transaction time (about 125 per second at 8 ms), and waiters queue on the row lock. This is acceptable because most namespaces see a handful of writers, batching raises entries per transaction, and the hot cases get admission control (K2).

**Replica safety.** A replica applies transactions in commit order. Since commit order equals `jid` order per namespace, at every moment a replica holds entries `1..k` for some `k` — a prefix. Any reader, on any replica, at any lag, gets a prefix and a cursor that is safe to continue from. With sequence-allocated ids, even the primary cannot offer that.

#### K2. Hot namespace

**Arithmetic.** Each commit holds the namespace lock for 8 ms, so the namespace's capacity is 1 / 0.008 = **125 transactions per second**. Arrivals are 300 per second. The backlog grows by 175 per second. Every waiting commit is blocked inside `SELECT ... FOR UPDATE` **while holding a pooled connection**. With 20 connections per pod, each pod's pool is fully occupied by waiters for this one namespace within a fraction of a second. Commits and deltas for unrelated namespaces on the same pod now wait in `getConnection()` and fail at the acquisition timeout. A lock queue has turned into a pool outage (the general mechanism is topic 03).

**Fixes.**
1. **Timeouts:** `lock_timeout = 500 ms`, so a waiter gives its connection back quickly, mapped to 429 with `Retry-After`. Hikari `connection-timeout` of about 1 s so unrelated requests fail fast instead of hanging. This limits damage but still lets one namespace occupy the pool.
2. **Admission before the connection (the real isolation):** a per-namespace gate in the service — a striped semaphore allowing one or two in-flight commits per namespace per pod, with a short bounded wait (section 4.1). Excess requests are rejected without ever taking a connection. One namespace can then occupy at most one or two connections per pod.
3. **Workload shape:** make the tool batch. 125 transactions per second x 1,000 operations is 125,000 entries per second of capacity instead of 125. Publish a per-namespace write rate limit so integrations are throttled at the gateway, and shorten the critical section (bulk-fetch rows, batched statements).

Monitor lock wait time per namespace and the top-N namespaces by commit rate; a hot namespace should be visible on a dashboard before it is visible in errors.

#### K3. Directory move deadlocks and cycles

**Same namespace, node-level locks.**
- *Deadlock:* T1 locks node `a` (to change its parent) and then needs `b` (to verify the destination); T2 locks `b` and then needs `a`. Each waits for the other. PostgreSQL's detector runs after `deadlock_timeout` (1 s by default) and aborts one with SQLSTATE `40P01`.
- *Worse — a cycle:* if each transaction only locks the row it updates and reads the other without a lock, both pass their cycle check against a snapshot in which the other move has not happened, and both commit: `a.parent = b` and `b.parent = a`. The two folders now form a loop detached from the root. Nothing errors; the subtree simply disappears from every listing and every device deletes it locally. This is write skew (topic 05): each transaction's invariant check read rows the other wrote.

With the namespace lock, moves in one namespace are serialised and the ancestor walk sees committed truth. Both problems vanish.

**Two namespaces, same shard.** The per-namespace lock *is* the deadlock: T1 holds X and wants Y, T2 holds Y and wants X. Fix with a global order: always acquire namespace locks in ascending `ns_id`, issuing the lock statements one at a time in that order rather than trusting the row order of a single `IN (...)` query. (Lock ordering in depth: topic 03.) When the namespaces are on different shards there is no shared transaction at all; that is A7.

**Unique-index deadlock.** T1 inserts `(parent, 'A')`, T2 inserts `(parent, 'B')`, both uncommitted. T1 now inserts `'B'`: the database cannot decide whether it is a duplicate until T2 finishes, so T1 waits. T2 inserts `'A'` and waits for T1. Deadlock, with no explicit lock in sight. Under the namespace lock the batches are serialised; without it, sort each batch's operations by `(parent, name)`.

**On a deadlock.** The transaction is already rolled back. Retry the whole commit from outside the transactional method (as in topic 01, J4), with jittered backoff and a small attempt cap; `commitId` makes that safe. Count deadlocks per code path: under this design they should be near zero, so a non-zero rate is a lock-ordering bug to find, not noise to retry away.

#### K4. Path-keyed schema

Renaming a folder with 2 million descendants under a `(ns_id, path)` key means **updating the key of 2 million rows**: each is a delete and insert in the primary index and every secondary index. Consequences:
- One enormous transaction (or many small ones during which the tree is half-renamed).
- Millions of row locks; any concurrent commit under that folder blocks or deadlocks. On engines that keep lock structures in memory this alone can be a problem.
- Gigabytes of write-ahead log in one burst: replicas fall behind, so `delta` reads go stale and CDC lags.
- The journal must contain either 2 million entries or a special "prefix renamed" entry that every client must interpret identically.
- The namespace lock is held for the duration: the namespace is frozen for minutes.

**Redesign.** `node(ns_id, node_id, parent_id, name)`: a rename or move updates **one row** and appends **one journal entry**. Descendants are untouched because they refer to their parent by id.

**What gets more expensive.**
- Resolving a path to a node is one indexed lookup per component (`ux_node_sibling`). Mitigation: clients address nodes by id after the first sync; paths are a presentation concern on the device. A short-lived server cache of path-prefix to id helps the web UI.
- Listing a whole subtree needs a recursive walk (recursive CTE or level-by-level queries on `(ns_id, parent_id)`).
- Cycle prevention now needs an ancestor walk on move; bounded by a depth limit.
- Deleting a folder is one tombstone; descendants become unreachable and need lazy cleanup, and clients must treat a folder delete as recursive.

**Conflicts.** Alice's edit addresses `node_id = 5300`; Bob's move changes the `parent_id` of an ancestor. They touch different rows and commute: both succeed in either order, and Alice's edit lands in the file's new location. With paths, Alice's commit to `/old/x.txt` after the rename either fails or silently recreates `/old/` containing only her file.

#### K5. Conflict resolution

Each device sends the operation with the **base revision** it edited from (`baseRev`, the `rev` of the node when it last synced). Under the namespace lock the server compares `baseRev` with the node's current `rev`:
- First device: equal, so the commit succeeds and the node gets a new `rev`.
- Second device: its `baseRev` is now stale, so it receives `CONFLICT (STALE_REV, serverRev)`. The server does not merge (it cannot interpret file contents) and does not pick a winner by timestamp (device clocks are unreliable). The client keeps the server's version under the original name and commits its own content as a new file named along the lines of "report (conflicted copy, laptop, 2026-11-30).docx". Both versions survive; a human decides.

| Case | Policy | Reason |
|---|---|---|
| Edit versus edit | First commit wins the name; second becomes a conflicted copy | No data lost |
| Edit after remote delete | The edit gets `CONFLICT`; the client re-creates the file as a new node | Unseen data beats a delete |
| Delete after remote edit | The delete's `baseRev` is stale; reject it. The device then receives the new version | Do not delete content the deleting user never saw |
| Move versus edit | Both succeed (different fields; `Move` checks `expectedParentId`, not content `rev`) | They commute with an id-based tree |
| Move versus move | Second gets `ALREADY_MOVED`; the client re-reads and usually drops its move | Deterministic; no cycles |
| Create versus create, same name | Second gets `NAME_TAKEN`; if the content id matches, the client adopts the server's node, otherwise conflicted-copy name | Two devices adding the same file is common and should converge |
| Names differing only by case | Rejected by the folded-name unique index | The tree must be representable on case-insensitive file systems |

**Why under the `jid` lock.** Compare-then-append must be atomic. Without it, two commits both read `rev = 5`, both pass, both append: a lost update presented as a clean history. The namespace lock makes "check base revision, allocate `jid`, write" one indivisible step, and it makes the outcome a function of commit order alone, so every device and every replica agrees which edit was first.

#### K6. Block reference counts

**Two interleavings that lose data.**

1. *Race with the sweeper.* Block H has `refcount = 1`, held by an old version about to be purged. A new commit asks "does H exist?" — yes — and skips the upload. The purge decrements H to 0. The sweeper deletes H. The commit then increments (recreating a counter for a blob that no longer exists, or updating zero rows). The journal now references a deleted block.
2. *Dual write.* The journal commit succeeds; the increment in the block index (another database) times out, or the pod dies between the two. H is referenced twice but counted once. Later a legitimate decrement takes it to zero while a live file still points at it. Non-idempotent decrements (a purge job retried after a timeout) under-count in the same way.

**Tolerable direction.** Over-counting leaks storage, which costs money and is repairable by an audit. Under-counting destroys user data. So: establish protection **before** a reference can become visible, remove protection only **after** the dereference is durable, and never act immediately on "zero".

**Hot rows.** Every commit referencing the all-zero block or a popular installer updates the same row: a row-lock queue, and on PostgreSQL a new row version per update, so heavy bloat (hot-row mechanics: topic 03; counter batching: topic 21). Exact counts for such blocks are worthless anyway.

**Scheme (section 4.4): no runtime counters.**
- **Touch before commit.** The commit path refreshes `last_ref_at` (and revives a condemned block) before the journal transaction. The conditional predicate limits this to one write per block per day; well-known blocks are `pinned` and never written or collected.
- **Offline mark.** A batch job over a consistent snapshot of the head tables and the retained journal produces the set of referenced hashes; anything in the block index but not in that set is a candidate.
- **Two-phase delete.** Phase 1 condemns candidates whose `last_ref_at` is at least 7 days older than the mark snapshot. Phase 2, at least 7 days later, deletes only rows still `CONDEMNED`; any commit that touched the block in between flipped it back to `LIVE`, and the conditional `DELETE` matches nothing.

**Why it is safe.** A commit referencing H touched H shortly before committing. For H to be deleted, it must have been untouched for 7 days before a mark snapshot and remain untouched for 7 more days. A touch followed by a commit seconds later cannot fit in that window. The grace periods must comfortably exceed the longest possible gap between touch and commit (bounded by the transaction timeout) plus snapshot and replication lag plus clock skew; days against seconds is the margin. A crash anywhere leaves a block alive longer than necessary, never shorter. (The same shape — mark-and-sweep racing with new references — is topic 13.)

**[Staff] The dedup side channel.** If the server answers "I already have H" for blocks uploaded by *other* users, a client can test whether a specific file exists somewhere in the system (confirming possession of a leaked document, for instance). And if knowing the hash is enough to commit a file containing that block, the hash becomes a capability: learn the hashes, obtain the content. Options: scope the "have it" answer to blocks the same user or team already references (lose cross-user upload savings; server-side storage dedup still works); always require the upload and dedup only at rest; or require proof of ownership (the client proves it holds the bytes, for example by hashing the block with a server nonce). This class of attack was demonstrated publicly against consumer sync products in the early 2010s, and cross-user client-side dedup was reportedly restricted as a result. Per-account scoping is the usual answer.

#### K7. Notification ordering and loss

**Reordering.** It does not matter, provided the notification is only a hint: `(ns_id, jid)` meaning "this namespace has reached at least this `jid`". The node keeps `max(jid)`; 104 arriving after 105 is ignored. The device never applies a notification; it calls `delta` from its own cursor, and the journal supplies the entries in order. If the notification carried the change itself (file names, content ids), ordering, duplication, and loss would all become correctness problems and the fan-out path would need the full machinery of topic 01, K4. Keeping the hint content-free is the design decision that makes this tier simple.

**Loss.** The device stays parked until its timeout, re-polls with the same cursor, and — if no node ever saw the hint — parks again. It converges on the next change to that namespace, or at the latest on its hourly safety `delta`. In practice hints are not lost in Kafka (the outbox and CDC deliver at least once); the realistic gaps are a node restart (covered by seeking back five minutes) and the register/check race (closed in J2). The safety `delta` exists to bound the cases nobody thought of.

**The replica loop.** The node says "namespace 7 changed, jid 105". The device calls `delta(cursor = 103)`; the replica has applied only up to 103 and returns nothing. The device long-polls with 103; the node knows 105 and answers `changed` instantly. The device loops at network speed until the replica catches up, multiplied by every device on that namespace. Break it by passing the hint along: `delta(..., minJid = 105)`. The service reads `namespace.last_jid` on the replica and, if it is below `minJid`, serves this request from the primary (or waits a few tens of milliseconds for the replica). `backoffSeconds` on an empty response is the backstop. (Replica staleness more generally: topics 05 and 06.)

**Consumer group?** No. Every node must see every hint, which is the opposite of what a group does (one consumer per partition). A unique group per node would work but adds coordinator state, a rebalance on every restart (mechanics in topic 01, K6), and committed offsets nobody wants. Use manual `assign()` on all partitions. Start position: **five minutes before now** via `offsetsForTimes`, to pre-fill the recent-changes map; never from a committed offset, because replaying hours of stale hints after an outage only produces a wake-up herd. Re-check the partition list periodically in case the topic grows, and alert on hint age (record timestamp versus now), since there is no group lag to watch.

#### K8. [Staff] Cursor expiry and journal compaction

**What is needed, and by whom.**
- *Sync* needs, for a device at cursor `c`, the final state of every node changed after `c`, including the fact of deletion. It does not need intermediate versions.
- *Version history* needs every entry from the last 180 days.
- *Current state* is entirely in the `node` head table (plus `content`).

So keep the journal as a **time window** (180 days plus margin), partitioned by month, and drop old partitions — a metadata operation with no vacuum debt (same reasoning as the outbox in topic 01, K2). Storage becomes about 86 TB of journal plus 100 TB of head instead of 876 TB. Tombstones in `node` (`deleted = true`) are purged after the same window. (An alternative is Kafka-style compaction — keep the latest entry per node forever — which keeps older cursors servable but makes purging row-by-row; compaction semantics are topic 22.)

**Recognising an expired cursor.** When a partition is dropped, each affected namespace's `oldest_jid` is advanced to the smallest retained `jid`. A `delta` with `cursor < oldest_jid - 1` cannot be answered completely — in particular, deletes that happened in the dropped range are no longer recorded anywhere — so the server returns `409 CURSOR_EXPIRED` rather than a partial answer. Returning what it has would recreate K1's silent divergence.

**What the device does.** A full re-listing, then reconciliation against its local database of previously synced files: a local file that was synced and unmodified but is now absent on the server was deleted remotely (move it to local trash rather than hard-delete, since this path is rare and risky); a local file that is new or modified is uploaded with a base revision, and the normal conflict rules apply.

**Consistent re-listing without a long snapshot.**
1. The first page returns `J0 = namespace.last_jid`, read in the same statement as the page.
2. The device pages through `node` by keyset (`WHERE ns_id = ? AND node_id > :last ORDER BY node_id LIMIT 1000`). Pages are read at different moments, so the listing is not a snapshot: some nodes reflect changes after `J0`, some do not.
3. The device then runs `delta` from `J0` to the present and applies entries idempotently: an entry is applied only if its `jid` is newer than what the device holds for that node; deletes arrive as entries.

Every change made during the listing has `jid > J0` and is therefore replayed in step 3; anything the listing already reflected is recognised as not newer and skipped. The result converges to the server state at the final cursor. The only requirement is that the journal still holds `J0` onward when step 3 runs, which is guaranteed unless a listing takes longer than the retention margin. No transaction stays open across requests, so there is no long-lived snapshot holding back vacuum on the shard.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| A device is permanently missing one file | Journal id assigned before commit (sequence or timestamp); cursor passed a gap | Per-namespace counter under a row lock: id order = commit order, gap-free |
| Unrelated namespaces fail with pool timeouts | Writers of one hot namespace wait on its lock while holding connections | `lock_timeout`, per-namespace admission before taking a connection, client batching |
| Folder vanished after two concurrent moves | Cycle created by write skew on node-level locks | Namespace lock; ancestor walk under the lock |
| Deadlocks on cross-folder moves | Two namespace locks taken in different orders | Lock in ascending `ns_id`; retry whole commit with the same `commitId` |
| Rename freezes a namespace for minutes | Path-keyed rows: every descendant rewritten | Node id + parent pointer: one row, one entry |
| Spurious "conflicted copy" files | Retried commit compared against its own first attempt | `commitId` idempotency record checked under the lock |
| File references a missing block | Reference count under-counted or raced with the sweeper | Touch before commit; offline mark; two-phase delete with a grace period |
| Notification pod heap fills in days | Waiters not removed on timeout or disconnect | Single removal path in `doFinally`; mutate sets inside `compute` |
| Device notices a change 90 s late | Check-then-register lost wake-up | Register first, then check |
| Database CPU spike during a notification deploy | Dropped long-polls reconnect and call `delta` | Drain over minutes, jitter, re-poll with the same cursor, seek-back on node start |
| Device spins between `delta` and long-poll | Replica behind the hint | Pass `minJid`; fall back to the primary; `backoffSeconds` |
| Constant mixed collections on long-poll nodes | 90-second objects promoted then die | Slim waiters, generational ZGC |
| Old device silently diverges after long absence | Served a partial delta from a truncated journal | `CURSOR_EXPIRED`, full re-listing from `J0` plus idempotent replay |
