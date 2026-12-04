# 33 — Solution: Playlists and Play-Count Events (Spotify)

Staff-level reference guide for `33-problem-playlist-and-play-events.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A playlist is an ordered set of **items with stable, client-generated ids**. Edits are commands that name items, never indices; each is applied under a per-playlist row lock, appended to an operation log with a revision number, and deduplicated by a client operation id. Removed items stay as tombstones long enough for stale offline edits to resolve their references; a conflict policy (Strategy) decides the few cases that are genuinely ambiguous. A play carries a **client-generated play id** persisted on the device before upload. The gateway acknowledges each play only after the broker has it. Royalty counts are never incremented from a stream: raw events are immutable, a batch job **merges** them by `(user_id, play_id)` into a canonical table partitioned by a value that is identical across retries, and counts are **recomputed and replaced**. A month closes against a table snapshot; anything arriving later becomes an adjustment computed as the difference between two snapshots. A separate streaming path serves the approximate public counter.

---

## 1. High-level design

```
                               PLAYLISTS                                        PLAYS
 Client (local op queue,                                   Client (durable play queue: play_id,
 optimistic local apply)                                   device_seq written at play start)
          |  POST /playlists/{id}/ops                                  |  POST /v1/plays:batch (<= 500)
          v                                                            v
 +-----------------------+                                  +---------------------------+
 | Playlist Service      |                                  | Play Gateway (stateless)  |
 | Command handlers +    |                                  | validate, admission ctl,  |
 | ConflictPolicy        |                                  | ack AFTER broker ack      |
 +----+-------------+----+                                  +-------------+-------------+
      | one tx:     | read                                                | acks=all
      v             v                                                     v
 +----------------------+   +----------------+              +---------------------------+
 | PostgreSQL, sharded  |   | Cache          |              | Kafka plays.raw           |
 | by playlist_id       |   | pl:{id}:{rev}  |              | key=user_id, 256 parts    |
 | playlist / item /    |   | (immutable)    |              +------+-------------+------+
 | playlist_op / outbox |   | pl:{id}:head   |                     |             |
 +----------+-----------+   +----------------+            speed path             batch path
            | CDC (topic 01)                                       v             v
            v                                       +------------------+  +---------------------------+
   Kafka playlist.changed                           | Stream job       |  | Lake sink (topic 12):     |
   -> cache refresh, follower                       | 24 h dedup state |  | raw, hourly buckets by    |
      "rev N available" push                        | -> public counter|  | ARRIVAL time, immutable   |
                                                    |   (approximate)  |  +-------------+-------------+
                                                    +------------------+                v
                                                                          +---------------------------+
                                                                          | Daily merge job           |
                                                                          | plays_canonical           |
                                                                          | key (user_id, play_id)    |
                                                                          | partition dedup_day       |
                                                                          +-------------+-------------+
                                                                                        v
                                                                          +---------------------------+
                                                                          | royalty_daily (REPLACED   |
                                                                          | per partition, never      |
                                                                          | incremented)              |
                                                                          +-------------+-------------+
                                                                                        v
                                                                          +---------------------------+
                                                                          | Royalty Ledger Service    |
                                                                          | PostgreSQL: periods,      |
                                                                          | snapshots, statements,    |
                                                                          | adjustments               |
                                                                          +---------------------------+
```

### Playlist write flow

1. The client applies the edit locally, queues an operation `{opId, baseRevision, op}` and sends it when it can.
2. The service authorises the actor (owner or collaborator), then opens one transaction on the playlist's shard:
   - `SELECT revision FROM playlist ... FOR UPDATE` serialises writers on this playlist.
   - If `(playlist_id, client_op_id)` is already in `playlist_op`, it is a retry: return the current head and the operations since the client's base.
   - The command handler executes against current rows, consulting the conflict policy if a reference is gone.
   - Insert the operation at `revision + 1`, bump the head, insert an outbox row.
3. Respond with the new revision plus the operations the client has not seen, so it converges without refetching the playlist.
4. CDC publishes `PlaylistChanged{id, revision}`; the cache is refreshed and followers are told a newer revision exists.

### Playlist read flow

`pl:{id}:head` gives the current revision; `pl:{id}:{rev}` is the materialised page set for that revision and is immutable, so it can be cached for a long time and never needs invalidating. A device that holds revision `r` asks for `ops since r` and applies the diff; if the gap is too large it fetches the snapshot.

### Play flow

1. At play start the client writes `{play_id, device_seq, track, started_at}` to durable local storage. It updates `ms_played` as playback proceeds.
2. The client uploads batches. The gateway validates each play, produces it to `plays.raw`, waits for the broker acknowledgments, and returns a per-play status. The client deletes only plays marked accepted or permanently rejected.
3. Speed path: a stream job with a 24-hour dedup window drives the public counter.
4. Batch path: raw events land in hourly arrival-time buckets. A daily job merges new arrivals into `plays_canonical`, recomputes `royalty_daily` for the affected days, and the ledger turns those into statements and adjustments.

---

## 2. Low-level design

### API contracts

```
POST /v1/playlists/{playlistId}/ops
Body: { "opId": "<uuid>", "baseRevision": 412,
        "op": { "type": "ADD",    "items": [{"itemId": "<uuid>", "trackId": 9912}], "after": {"itemId": "<uuid>"} } }
      | { "type": "REMOVE", "itemIds": ["<uuid>", ...] }
      | { "type": "MOVE",   "itemIds": ["<uuid>", ...], "after": {"start": true} }
      | { "type": "RENAME", "name": "Road trip" }
200:  { "revision": 415, "applied": true, "missedOps": [ {"revision": 413, ...}, {"revision": 414, ...} ] }
200:  { "revision": 415, "applied": false, ... }      # duplicate opId, or a no-op (remove of a removed item)
409:  { "code": "RESYNC_REQUIRED" }                    # baseRevision older than retained history
422:  { "code": "PLAYLIST_FULL" }

GET  /v1/playlists/{playlistId}?revision=415&cursor=<rank>&limit=100
GET  /v1/playlists/{playlistId}/ops?since=412

POST /v1/plays:batch
Body: { "deviceId": "...", "deviceNow": "2026-04-09T07:01:12.120Z",
        "plays": [ { "playId": "<uuid>", "deviceSeq": 88214, "trackId": 9912,
                     "startedAt": "2026-03-28T21:14:03Z", "msPlayed": 190000,
                     "final": true, "offline": true, "context": "playlist:77" }, ... ] }
200:  { "results": [ {"playId": "...", "status": "ACCEPTED"},
                     {"playId": "...", "status": "REJECTED", "reason": "UNKNOWN_TRACK"},   # do not retry
                     {"playId": "...", "status": "RETRY"} ],
        "ackedThroughSeq": 88213 }
429 / 503: Retry-After: <seconds>
```

### Playlist schema (PostgreSQL, per logical shard)

```sql
CREATE TABLE playlist (
    playlist_id   BIGINT       PRIMARY KEY,
    owner_id      BIGINT       NOT NULL,
    name          TEXT         NOT NULL,
    collaborative BOOLEAN      NOT NULL DEFAULT false,
    revision      BIGINT       NOT NULL DEFAULT 0,       -- head; also the snapshot id clients see
    item_count    INT          NOT NULL DEFAULT 0,       -- live items only
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE playlist_item (
    playlist_id   BIGINT       NOT NULL,
    item_id       UUID         NOT NULL,                 -- client-generated; one per entry, not per track
    track_id      BIGINT       NOT NULL,
    rank          TEXT COLLATE "C" NOT NULL,             -- fractional rank; generation is topic 09
    added_by      BIGINT       NOT NULL,
    added_rev     BIGINT       NOT NULL,
    removed_rev   BIGINT,                                -- tombstone: kept so stale edits can resolve anchors
    removed_at    TIMESTAMPTZ,
    PRIMARY KEY (playlist_id, item_id)
);
-- Ordered reads and "next rank after this one". Includes tombstones on purpose (anchor resolution).
CREATE INDEX ix_item_order ON playlist_item (playlist_id, rank, item_id);
-- Tombstone purge.
CREATE INDEX ix_item_tombstone ON playlist_item (removed_at) WHERE removed_rev IS NOT NULL;

CREATE TABLE playlist_op (
    playlist_id   BIGINT       NOT NULL,
    revision      BIGINT       NOT NULL,
    client_op_id  UUID         NOT NULL,
    actor_id      BIGINT       NOT NULL,
    base_revision BIGINT       NOT NULL,
    op            JSONB        NOT NULL,                 -- the command, plus what it resolved to
    applied_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (playlist_id, revision)
);
CREATE UNIQUE INDEX ux_op_client ON playlist_op (playlist_id, client_op_id);
```

### Play storage

Lake tables (Iceberg-style; names are illustrative):

```
plays_raw        partitioned by received_hour            immutable once the hour is sealed
plays_canonical  partitioned by dedup_day, bucketed by user_id
                 key (user_id, play_id)
                 columns: track_id, device_id, device_seq, ms_played (max so far),
                          started_at_device, effective_started_at, period (YYYY-MM, from effective time, UTC),
                          country, product, offline, first_received_at, fraud_flag
royalty_daily    partitioned by dedup_day; (period, track_id, country, product, rule_version) -> streams
```

Ledger (PostgreSQL):

```sql
CREATE TABLE royalty_period (
    period      CHAR(7)     PRIMARY KEY,                 -- '2026-03'
    status      VARCHAR(12) NOT NULL,                    -- OPEN -> CLOSING -> CLOSED
    version     INT         NOT NULL DEFAULT 0,
    closed_at   TIMESTAMPTZ
);

-- One row per accounting action on a source period. The snapshot pair makes it reproducible.
CREATE TABLE period_accounting (
    source_period     CHAR(7)     NOT NULL,
    seq               INT         NOT NULL,              -- 0 = close, 1..n = adjustments
    kind              VARCHAR(12) NOT NULL,              -- 'CLOSE' | 'ADJUSTMENT' | 'RESTATEMENT'
    from_snapshot     BIGINT,                            -- NULL for the close
    to_snapshot       BIGINT      NOT NULL,              -- canonical-table snapshot now accounted for
    rule_version      INT         NOT NULL,
    statement_period  CHAR(7)     NOT NULL,              -- the statement these lines appear on
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_period, seq)
);

CREATE TABLE statement_line (
    statement_period  CHAR(7)     NOT NULL,
    source_period     CHAR(7)     NOT NULL,
    seq               INT         NOT NULL,
    licensor_id       BIGINT      NOT NULL,
    country           CHAR(2)     NOT NULL,
    product           VARCHAR(16) NOT NULL,
    streams           BIGINT      NOT NULL,              -- negative on downward adjustments
    PRIMARY KEY (statement_period, source_period, seq, licensor_id, country, product),
    FOREIGN KEY (source_period, seq) REFERENCES period_accounting
);
```

### Key classes: Command and Strategy

```java
/** Command: a serialisable, replayable description of an edit. Refers to items by id, never by index. */
public sealed interface PlaylistOp permits AddItems, RemoveItems, MoveItems, Rename {
    UUID opId();
}
public record NewItem(UUID itemId, long trackId) {}
public record AddItems(UUID opId, List<NewItem> items, Anchor after) implements PlaylistOp {}
public record RemoveItems(UUID opId, List<UUID> itemIds) implements PlaylistOp {}
public record MoveItems(UUID opId, List<UUID> itemIds, Anchor after) implements PlaylistOp {}
public record Rename(UUID opId, String name) implements PlaylistOp {}

public sealed interface Anchor permits Anchor.Start, Anchor.End, Anchor.After {
    record Start() implements Anchor {}
    record End() implements Anchor {}
    record After(UUID itemId) implements Anchor {}
}

/** One handler per command type; executes against current rows inside the caller's transaction. */
public interface OpHandler<T extends PlaylistOp> {
    Class<T> type();
    Applied apply(PlaylistTx tx, T op);
}
public record Applied(int itemCountDelta, boolean noop) {
    public static Applied noop() { return new Applied(0, true); }
    public static Applied of(int delta) { return new Applied(delta, false); }
}

/** Strategy: what to do when two edits cannot both be honoured literally. Selected per playlist type. */
public interface ConflictPolicy {
    Anchor onUnresolvableAnchor(Anchor.After missing);   // default: End
    boolean moveResurrectsRemovedItem();                  // default: false (remove wins)
    boolean allowDuplicateTracks();                       // default: true
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Playlist order model | Item rows with stable ids, fractional ranks, tombstones | Edits commute; an insert writes one row; stale edits still resolve | **Array column**: whole-value rewrite and lost updates. **Integer positions**: O(n) renumbering and index-based ambiguity |
| Playlist store | PostgreSQL, 1,024 logical shards by `playlist_id` on about 128 clusters | Row lock + multi-row transaction (items, op log, outbox) per playlist | **Cassandra**: natural fit for the data size and a legitimate choice; the per-playlist compare-and-set becomes a lightweight transaction (several round trips) and the multi-table atomic write becomes a logged batch within one partition. Worth saying you would consider it at this row count |
| Writer serialisation | `SELECT ... FOR UPDATE` on the playlist head | Allocates revisions, makes the size cap and rank neighbourhood consistent | **Optimistic revision check**: works, costs retries during collaborative bursts for no gain. **Full CRDT, multi-master**: unnecessary without multi-region writes; caps and dedup policies become unenforceable |
| Playlist read cache | Immutable entries keyed by `(id, revision)` plus a head pointer | No invalidation races; 35M followers read the same cached pages | Mutable cache entry per playlist: needs the set-if-newer dance on every write |
| Play ingestion | Kafka `plays.raw`, key `user_id`, `acks=all` | Durable buffer in front of everything; replay | Writing straight to object storage from the gateway: tiny files or long buffering before durability |
| Royalty-grade dedup | Batch merge into a canonical lake table keyed `(user_id, play_id)`, partition `dedup_day` | Window of 30+ days without stateful streaming; reproducible | **Streaming dedup with 30-day state**: terabytes of state, slow restores, and still increments (K2). **Key-value dedup index** (wide-column store with TTL): viable alternative to the lake merge, adds an online dependency and a check-then-write gap |
| Counting | Recompute and replace partitions | Idempotent by construction; re-runs and late data are the same code path | `count = count + 1` anywhere on the royalty path |
| Public counter | Stream job, 24 h dedup, approximate | Seconds of latency | Reading it from the batch path: a day late |
| Period accounting | Close against a table snapshot; adjustments as snapshot differences | Closed statements immutable and reproducible | Reopening and editing closed periods |

---

## 4. Production code and configuration

### 4.1 Applying a playlist operation

```java
@Service
public class PlaylistCommandService {                        // not transactional; see topic 01 for why two beans
    private final Authorizer authorizer;                      // cached owner/collaborator check, outside the tx
    private final PlaylistOpExecutor executor;

    public ApplyResult submit(long playlistId, long actorId, long baseRevision, PlaylistOp op) {
        authorizer.requireEditor(playlistId, actorId);
        return executor.apply(playlistId, actorId, baseRevision, op);
    }
}

@Component
class PlaylistOpExecutor {
    private static final int MAX_MISSED_OPS = 200;
    private final JdbcClient jdbc;
    private final OpHandlers handlers;                        // Map<Class<? extends PlaylistOp>, OpHandler<?>>
    private final ConflictPolicies policies;
    private final ObjectMapper json;

    @Transactional(timeout = 2)
    public ApplyResult apply(long playlistId, long actorId, long baseRevision, PlaylistOp op) {
        // 1. Serialise writers on this playlist. Session lock_timeout (500 ms) bounds the wait.
        PlaylistHead head = jdbc.sql("""
                SELECT revision, item_count, collaborative FROM playlist
                 WHERE playlist_id = :id FOR UPDATE""")
            .param("id", playlistId)
            .query(PlaylistHead.class).optional()
            .orElseThrow(PlaylistNotFoundException::new);

        // 2. Too old to interpret safely: history and tombstones it depends on may be purged (J7).
        if (baseRevision < oldestRetainedRevision(playlistId)) throw new ResyncRequiredException();

        // 3. Idempotency: a retried operation returns the current state, applies nothing.
        boolean seen = jdbc.sql("""
                SELECT count(*) FROM playlist_op
                 WHERE playlist_id = :id AND client_op_id = :opId""")
            .param("id", playlistId).param("opId", op.opId())
            .query(Long.class).single() > 0;
        if (seen) return ApplyResult.notApplied(head.revision(), missedOps(playlistId, baseRevision));

        // 4. Command executes against current rows. The policy is consulted only on real conflicts.
        long next = head.revision() + 1;
        PlaylistTx tx = new PlaylistTx(jdbc, playlistId, next, head.itemCount(), policies.forPlaylist(head));
        Applied applied = handlers.handlerFor(op).apply(tx, op);
        if (applied.noop()) return ApplyResult.notApplied(head.revision(), missedOps(playlistId, baseRevision));

        // 5. Log, bump the head, publish through the outbox (topic 01).
        jdbc.sql("""
                INSERT INTO playlist_op (playlist_id, revision, client_op_id, actor_id, base_revision, op)
                VALUES (:id, :rev, :opId, :actor, :base, CAST(:op AS jsonb))""")
            .param("id", playlistId).param("rev", next).param("opId", op.opId())
            .param("actor", actorId).param("base", baseRevision).param("op", write(op))
            .update();
        jdbc.sql("""
                UPDATE playlist SET revision = :rev, item_count = item_count + :delta, updated_at = now()
                 WHERE playlist_id = :id""")
            .param("rev", next).param("delta", applied.itemCountDelta()).param("id", playlistId)
            .update();
        tx.outbox("PlaylistChanged");

        return ApplyResult.applied(next, missedOps(playlistId, baseRevision));
    }

    /** Operations the client has not seen, so it can converge by diff. Capped; beyond that it refetches. */
    private MissedOps missedOps(long playlistId, long baseRevision) { /* SELECT ... WHERE revision > :base LIMIT 201 */ }
}

@Component
final class AddItemsHandler implements OpHandler<AddItems> {
    @Override public Class<AddItems> type() { return AddItems.class; }

    @Override
    public Applied apply(PlaylistTx tx, AddItems op) {
        List<NewItem> fresh = tx.withoutExistingItemIds(op.items());     // same items re-sent under a new opId
        if (!tx.policy().allowDuplicateTracks()) fresh = tx.withoutLiveTracks(fresh);
        if (fresh.isEmpty()) return Applied.noop();
        tx.requireCapacity(fresh.size());                                 // 10,000 cap; safe under the head lock
        Gap gap = tx.gapAfter(op.after());                                // (rank of anchor, next rank after it)
        List<String> ranks = Ranks.spread(gap.low(), gap.high(), fresh.size());   // fractional ranks: topic 09
        tx.insertItems(fresh, ranks);
        return Applied.of(fresh.size());
    }
}

@Component
final class MoveItemsHandler implements OpHandler<MoveItems> {
    @Override public Class<MoveItems> type() { return MoveItems.class; }

    @Override
    public Applied apply(PlaylistTx tx, MoveItems op) {
        List<ItemRow> rows = tx.findItems(op.itemIds());                  // live and tombstoned
        List<UUID> movable = new ArrayList<>();
        for (UUID id : op.itemIds()) {                                    // keep the order the user chose
            rows.stream().filter(r -> r.itemId().equals(id)).findFirst().ifPresent(r -> {
                if (r.live()) movable.add(id);
                else if (tx.policy().moveResurrectsRemovedItem()) { tx.resurrect(id); movable.add(id); }
            });
        }
        if (movable.isEmpty()) return Applied.noop();                     // remove wins
        Gap gap = tx.gapAfter(op.after(), movable);                       // anchor must not be one of the moved items
        tx.updateRanks(movable, Ranks.spread(gap.low(), gap.high(), movable.size()));
        return Applied.of(0);
    }
}
```

Anchor resolution inside `PlaylistTx`:

```java
Gap gapAfter(Anchor anchor, List<UUID> excluding) {
    return switch (anchor) {
        case Anchor.Start s -> new Gap(null, firstRank(excluding));
        case Anchor.End e   -> new Gap(lastRank(excluding), null);
        case Anchor.After a -> rankOf(a.itemId())                         // found even if tombstoned
                .map(r -> new Gap(r, nextRankAfter(r, excluding)))
                .orElseGet(() -> gapAfter(policy.onUnresolvableAnchor(a), excluding));   // purged: Strategy decides
    };
}
// nextRankAfter: SELECT rank FROM playlist_item
//                 WHERE playlist_id = :id AND rank > :r AND item_id NOT IN (:excluding)
//                 ORDER BY rank LIMIT 1          -- uses ix_item_order; tombstones included on purpose
```

### 4.2 Play gateway: acknowledge after the broker does, per play

```java
@RestController
class PlayIngestController {
    private static final int MAX_BATCH = 500;
    private static final Duration DEADLINE = Duration.ofSeconds(3);

    private final KafkaTemplate<String, PlayEnvelope> kafka;
    private final PlayValidator validator;
    private final Semaphore inFlightBatches = new Semaphore(300);     // 300 x ~200 KB = ~60 MB of request data per pod

    @PostMapping("/v1/plays:batch")
    ResponseEntity<BatchResult> ingest(@AuthenticationPrincipal UserPrincipal user, @RequestBody PlayBatch batch) {
        if (batch.plays().size() > MAX_BATCH) return ResponseEntity.status(413).build();
        if (!inFlightBatches.tryAcquire()) return overloaded();        // never queue what you cannot hold
        try {
            Instant receivedAt = Instant.now();
            List<PlayResult> results = new ArrayList<>(batch.plays().size());
            List<Pending> pending = new ArrayList<>();

            for (ClientPlay p : batch.plays()) {
                Optional<String> invalid = validator.check(p);
                if (invalid.isPresent()) { results.add(PlayResult.rejected(p.playId(), invalid.get())); continue; }
                try {
                    var record = new ProducerRecord<>("plays.raw", Long.toString(user.id()),
                            PlayEnvelope.of(user.id(), batch.deviceId(), batch.deviceNow(), receivedAt, p));
                    pending.add(new Pending(p.playId(), kafka.send(record)));   // producer batches across requests
                } catch (RuntimeException e) {                                  // buffer full, metadata timeout
                    results.add(PlayResult.retry(p.playId()));
                }
            }

            long deadline = System.nanoTime() + DEADLINE.toNanos();
            for (Pending x : pending) {
                try {
                    x.future().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                    results.add(PlayResult.accepted(x.playId()));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    results.add(PlayResult.retry(x.playId()));
                } catch (ExecutionException | TimeoutException e) {
                    results.add(PlayResult.retry(x.playId()));          // unknown outcome: may still land; dedup absorbs it
                }
            }
            return ResponseEntity.ok(new BatchResult(results));
        } finally {
            inFlightBatches.release();
        }
    }

    private ResponseEntity<BatchResult> overloaded() {
        long retryAfter = ThreadLocalRandom.current().nextLong(5, 120); // spread the herd
        return ResponseEntity.status(429).header(HttpHeaders.RETRY_AFTER, Long.toString(retryAfter)).build();
    }
}
```

```yaml
server:
  shutdown: graceful                       # finish in-flight requests; nothing is buffered beyond them
spring:
  lifecycle:
    timeout-per-shutdown-phase: 20s
  kafka:
    producer:
      acks: all
      compression-type: lz4
      batch-size: 262144                   # batching lives here, not in application memory
      properties:
        enable.idempotence: true
        linger.ms: 10
        request.timeout.ms: 2000
        delivery.timeout.ms: 2500          # must be >= linger.ms + request.timeout.ms; below the 3 s request deadline
        max.block.ms: 500                  # a full buffer fails fast into RETRY instead of parking request threads
```

### 4.3 Canonical merge and replace-style aggregation (Spark SQL on an Iceberg-style table)

```sql
-- Input: raw hours sealed since the last successful run. Re-running with the same input is a no-op.
MERGE INTO plays_canonical t
USING (
    SELECT user_id, play_id, dedup_day,
           max(ms_played)                               AS ms_played,              -- idempotent, commutative, associative
           min(received_at)                             AS first_received_at,
           min_by(effective_started_at, received_at)    AS effective_started_at,   -- taken from the first arrival
           min_by(period, received_at)                  AS period,
           any_value(track_id) AS track_id, any_value(country) AS country, any_value(product) AS product
      FROM plays_raw
     WHERE received_hour >= :from_hour AND received_hour < :to_hour
     GROUP BY user_id, play_id, dedup_day
) s
ON  t.dedup_day = s.dedup_day AND t.user_id = s.user_id AND t.play_id = s.play_id
WHEN MATCHED AND s.ms_played > t.ms_played THEN
     UPDATE SET t.ms_played = s.ms_played                 -- attribution fields are never changed after first insert
WHEN NOT MATCHED THEN
     INSERT *;

-- Recompute, do not increment. Only the days the merge touched.
INSERT OVERWRITE royalty_daily
SELECT dedup_day, period, track_id, country, product, :rule_version AS rule_version, count(*) AS streams
  FROM plays_canonical
 WHERE dedup_day IN (:touched_days) AND ms_played >= 30000 AND NOT fraud_flag
 GROUP BY dedup_day, period, track_id, country, product;
```

`min_by` and `any_value` exist in recent Spark SQL versions; `INSERT OVERWRITE` replaces only the touched partitions when dynamic partition overwrite is in effect. Check both against the engine version in use.

### 4.4 Ledger: adjustment as a snapshot difference, loaded once

```java
@Transactional
public void recordAdjustment(String sourcePeriod, long toSnapshot, int ruleVersion,
                             String statementPeriod, List<LineDelta> deltas) {
    // Lock the source period; only CLOSED periods take adjustments.
    PeriodRow period = periods.lock(sourcePeriod);                       // SELECT ... FOR UPDATE
    if (period.status() != PeriodStatus.CLOSED) throw new IllegalStateException("period not closed");

    AccountingRow last = accounting.latest(sourcePeriod);                // highest seq
    if (last.toSnapshot() >= toSnapshot) return;                         // this snapshot is already accounted: re-run is a no-op

    int seq = last.seq() + 1;
    accounting.insert(sourcePeriod, seq, "ADJUSTMENT", last.toSnapshot(), toSnapshot, ruleVersion, statementPeriod);
    lines.batchInsert(statementPeriod, sourcePeriod, seq, deltas);       // deltas = agg(toSnapshot) - agg(last.toSnapshot)
}
```

The deltas are computed by the batch tier with two time-travel reads of the same aggregate query; the transaction above only records them. The primary key `(source_period, seq)` and the snapshot check make a crashed-and-re-run load safe.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Two systems, two guarantees

| Thing | Guarantee | Why |
|---|---|---|
| Playlist edit | Linearisable per playlist; durable before acknowledgment; idempotent | Collaborators must converge; an acknowledged edit must not vanish |
| Follower read | Eventually consistent, monotonic per device (never go back a revision) | A second of staleness is invisible; going backwards is not |
| Play report at ingestion | Durable before acknowledgment; at-least-once; no ordering needed | The client deletes its copy on acknowledgment. Duplicates are cheap to remove later; losses cannot be recovered |
| Public counter | Approximate, seconds late | Display only |
| Royalty count | Exact with respect to the set of plays received; reproducible; a day late is fine | Money and contracts; auditability beats freshness |

Only playlist edits need a transactional store on the request path. The play path needs a durable log, not a database: there is nothing to validate against current state, so putting a transaction per play in front of 200,000 events/s buys nothing. The royalty count gets its exactness from deterministic recomputation, not from transactions on the hot path.

#### A2. Playlist storage and the 35-million-follower playlist

Shard by `playlist_id` (hash; logical shards mapped to clusters). Every operation addresses one playlist, so every transaction is single-shard. 160 billion item rows at roughly 120 bytes plus indexes is on the order of 35 TB: about 128 clusters at under 300 GB each. A user's list of playlists (their "rootlist") is itself an ordered list keyed by user and can reuse the same machinery in a store sharded by `user_id`.

The 35-million-follower playlist:
- **Write:** one operation on one playlist, exactly like any other. A few rows change. One `PlaylistChanged` event.
- **Must not do:** fan the change out to 35 million follower rows, or push the new contents to 35 million devices. Followers hold a reference `(playlist_id, last seen revision)`.
- **Read:** devices learn that a newer revision exists (a lightweight notification to connected devices, or on next open) and fetch `ops since r` or the page set for the new revision. Because `pl:{id}:{rev}` is immutable, the first reader populates it and everyone else hits the cache; it can sit behind a CDN. Protect the first population against a stampede (topic 06) and add jitter to the notification so 35 million devices do not fetch in the same second.

#### A3. Play ingestion capacity

- **Gateway:** online clients upload one or two plays per request, so about 120,000 requests/s at peak. At 1,500 requests/s per pod with headroom: 80 pods.
- **Throughput:** 200,000 x 400 B = 80 MB/s peak, 29 MB/s average, 2.5 TB/day raw. Seven days at replication factor 3 is about 52 TB before compression, perhaps a third of that with lz4.
- **Partitions:** 256. That is under 800 plays/s per partition at peak; the number is chosen for consumer parallelism in the speed path and headroom, not broker throughput. `min.insync.replicas=2`.
- **Key:** `user_id`. It spreads evenly, keeps one user's plays in order for "recently played", and keeps a device's retries on one partition so the speed path's dedup state is local.
- **Why not `track_id`:** on an album release night a handful of tracks take a large share of all plays; those partitions and the consumers that own them saturate while others idle. The royalty path does not need per-track co-location because it aggregates in batch. (Hot-key mechanics: topics 03, 07, 18.)

#### A4. Where plays are lost and doubled

| Hop | Loss | Duplication |
|---|---|---|
| Device, before upload | App killed before the play record is written; local queue evicted when storage is full; uninstall | — |
| Device upload | — | Timeout after the server accepted; app crash between response and local delete; restore from a device backup |
| Gateway | Acknowledging before the broker does (J1); dropping on overload instead of rejecting | Client told RETRY for a send that later succeeded |
| Kafka | `acks=1` with a leader failure; unclean leader election; retention expiring before the sink catches up | Producer retries without idempotence; mirror replays |
| Lake sink | Offsets committed before files are durable | Files committed twice after a crash (topic 12) |
| Merge and aggregate | A sealed raw hour skipped by the job | Re-run of an incrementing job |
| Ledger load | — | Re-run of a non-idempotent load |

**Measuring loss.** Each install numbers its plays with a monotonically increasing `device_seq`, written at play start. In the canonical table, a gap in a device's sequence that is still open after 35 days is a play that was recorded on the device and never arrived. The gap rate is the end-to-end loss metric, broken down by app version and platform. Add client-reported counters for plays dropped locally (queue overflow). The gateway also returns `ackedThroughSeq`, which lets a device notice that the server has less than it believes (used in A7).

#### A5. One pipeline or two

Two. The requirements pull apart:

- The counter must emit before late data arrives; the royalty count must include late data up to 30 days and be corrected by fraud filters that run later.
- A streaming job that holds 30 days of dedup state is fragile (K2), and any bug requires reprocessing a stream.
- The batch path is a pure function of immutable inputs, which is what an auditor wants.

The cost is two implementations of "what is a qualifying stream". Contain it: one shared library for qualification and for the merge reducer, used by both; and a continuously monitored divergence between the stream total and the batch total per day (expected: small and stable). Topic 18 covers the general Lambda-versus-Kappa argument; here the audit requirement decides it.

#### A6. When to close a month

| Option | Effect |
|---|---|
| Wait 35 days after month end | Nearly complete, but statements are five weeks late |
| Close at month end plus a few days, ignore later arrivals | Systematically underpays tracks that are played offline (downloads, flights, commutes) |
| **Close at month end + 7 days; later arrivals become prior-period adjustments on the next statement** | Statements are timely and immutable; nothing is dropped |

With the assumed lateness curve, 8% of plays are offline and 1% of those arrive after 7 days: 0.08% of 187 billion is about 150 million plays a month flowing through adjustments. That is small enough to be routine and far too large to discard. Set a final cut-off (for example 90 days) after which arrivals are quarantined and reviewed, since something that late is more likely a bug or abuse than a phone in a drawer.

#### A7. [Staff] Multi-region

**Playlists.** Give each playlist a home region (its owner's). All writes for it go there; other regions forward. The remote collaborator pays a cross-region round trip, which is acceptable because the client applies edits locally first and syncs in the background, so server latency is not interaction latency. Reads are served in every region from replicated data and the immutable revision cache. Multi-master with a sequence CRDT is possible because the operations are id-based, but the size cap, duplicate policy and revision numbering all need a single writer, so it is not worth it.

Failover with asynchronous replication loses the tail of the operation log. Recovery uses the clients:
- Revisions carry a region epoch, so a revision number reissued by the new home region can never be confused with the lost one in caches or on devices.
- A device that holds a revision the new region does not have re-submits its own recent operations (clients keep the last operations they sent, acknowledged or not). They are idempotent by `opId`.
- Edits made by devices that never reconnect are lost; that is the stated RPO.

**Plays.** Ingest in the nearest region into a regional Kafka; sink regionally; the canonical merge is global, so a play uploaded to two regions around a failover collapses on `(user_id, play_id)`. A region loss can lose plays that were acknowledged but not yet replicated out. Mitigations: `acks=all` across three zones makes that a full-region event only; devices keep acknowledged plays for a further day or two before deleting, and re-upload when `ackedThroughSeq` from the new region is lower than what they hold.

### Java, Spring Boot, and concurrency

#### J1. Acknowledge-then-buffer

**Loss per deploy.** Each pod handles 200,000 / 80 = 2,500 plays/s and holds up to 2 seconds of them: up to 5,000 plays in memory. A rolling deploy terminates all 80 pods: up to 400,000 plays at peak, roughly half that on average. Twice a week. At a commonly quoted order of magnitude of a fraction of a cent per stream this is small money, but it is a systematic undercount that the contract says is zero.

**Why nothing shows it.** The gateway returned 202, so client error rates are flat. Kafka saw no failed produce requests because the records were never sent. The client deleted its copy. The only place the plays exist is a heap that no longer exists. Only an end-to-end measure (device sequence gaps, A4) reveals it.

**Other loss paths in the same code:**
- OOM kill or node loss: same as a deploy, without warning.
- `kafkaTemplate.send` returns a future that nobody inspects; a failed send (record too large, delivery timeout) is silent.
- If `send` throws synchronously (buffer full past `max.block.ms`), the `forEach` aborts and the rest of the drained chunk is gone.
- A Kafka outage makes the queue grow without bound until the pod dies with everything in it.

**The contract.** The gateway answers after the broker has acknowledged each record with `acks=all`, and answers **per play**: accepted, rejected permanently, or retry (section 4.2). The client deletes only on accepted or rejected. Because plays carry a client id, "retry" is always safe to say.

**Where batching lives.** In the Kafka producer (`linger.ms`, `batch.size`), which batches across concurrent requests while each request waits on its own futures, and on the device, which groups plays per upload. Application-level buffering between the acknowledgment and the durable write is the bug. With graceful shutdown, a terminating pod finishes its in-flight requests, and there is nothing else to lose.

#### J2. Reconnect burst

5,000,000 x 40 = 200 million plays in about 60 seconds = 3.3 million/s, roughly **16 times** normal peak.

- **J1's buffer:** 200 million plays at around 1 KB each as Java objects is about 200 GB across 80 pods, 2.5 GB per pod against a 2 GB heap. Pods die within the minute, taking acknowledged plays with them. Restarted pods receive the same flood.
- **`CallerRunsPolicy`:** when the queue is full the request thread does the work itself. That is backpressure of a kind, but it turns every Tomcat thread into a slow producer, starves health checks, and gives clients no signal: they see slow responses and time out, then retry immediately, increasing load.

**Admission control:**
- A semaphore bounds in-flight batches per pod so memory is bounded by construction (300 batches of at most about 200 KB).
- Over the limit, answer `429` with a **randomised** `Retry-After` (5–120 s). Rejecting is cheap; queueing is not.
- Client contract: at most 500 plays per request; exponential backoff with full jitter; honour `Retry-After`; upload oldest first; do not upload on every connectivity flap.
- Autoscaling is too slow for a one-minute spike (topic 07); headroom plus shedding is the answer.

**Drain time.** If the tier can do 300,000 plays/s and normal load at that hour is 150,000/s, the spare 150,000/s drains 200 million in about 22 minutes. That does not matter: these plays are already hours or days late by nature, and the only real-time consumer (the public counter) tolerates it. Say so explicitly; shedding load is correct here precisely because the data is not time-critical and the device still holds it.

#### J3. Partial failure in a batch

The response lists a status per play (section 2). The three invalid plays are `REJECTED` with a reason and the client drops them (and reports a local counter). The twenty unconfirmed are `RETRY`. The other 477 are `ACCEPTED` and deleted.

All-or-nothing is the worst choice because the device's queue is ordered and persistent: one permanently invalid record makes every upload fail, forever, and the device accumulates plays until its queue overflows and starts evicting. It is the poison-pill problem (topic 04) moved onto 250 million phones, where you cannot deploy a fix quickly. Rejected plays should also be sampled to a quarantine topic so a validation bug on the server is visible.

A send reported as `RETRY` that lands 200 ms later is now in Kafka once; the client uploads it again; it is in Kafka twice with the same `(user_id, play_id)`. The merge collapses it. This is why the deadline can be short and the answer can be pessimistic: with a stable id, "unknown" is treated as "retry" at no cost in correctness. (Compare payments in topic 02, where an unknown outcome is expensive.)

#### J4. Play identity

- **Generated on the device at play start, persisted before playback is reported**, in the same local write as the play record. Every retry, from any process lifetime, then carries the same id.
- **Gateway-generated UUID:** each retry of the same play gets a new id, so it defeats dedup entirely while looking like it has an id. The id must come from the party that retries.
- **Derived key for old clients:** `hash(user_id, device_id, track_id, started_at_device_ms)`. Weaknesses: `device_id` may change on reinstall; a device whose clock is adjusted between retries is not an issue (the recorded timestamp is stored, not re-read), but two plays of the same track started in the same millisecond collide (practically impossible for one device); and a client that re-derives `started_at` instead of storing it produces different keys per retry. Treat it as best effort, measure the duplicate rate by app version, and force-upgrade.
- **Scoped by user:** ids are client-supplied and untrusted. Keying on `(user_id, play_id)` means a client can only collide with itself; it cannot suppress another user's plays by guessing or replaying ids. `user_id` comes from the authenticated session, not the payload.

Validation worth doing in the gateway: UUID shape, `ms_played` not exceeding track length plus tolerance, known track id, sane batch size. Fraud analysis is a separate, later stage.

#### J5. Position-based edits

**Interleaving.** Playlist is `[A, B, C, D]`. Alice, looking at that, removes C: `remove(index = 2)`. Before her request arrives, Bob's `insert(X, index = 0)` is applied: `[X, A, B, C, D]`. Alice's request is then applied atomically and correctly as written: index 2 is now B. B is deleted; C remains. No lock prevents this, because each request is individually consistent. The defect is that an index only has meaning relative to a version of the list the server is no longer at.

**Commands** (section 2): `AddItems(items with client ids, after anchor)`, `RemoveItems(item ids)`, `MoveItems(item ids, after anchor)`, `Rename`. Each refers to **item ids** and to an **anchor item**, not to positions. Alice's edit becomes "remove item c1", which means the same thing whatever Bob did. Commands are immutable records, serialised into the op log, which gives replay, audit, diff-based sync and undo for free.

**Strategy.** Most concurrent pairs now commute and need no decision. The ones that do:

| Conflict | Default policy |
|---|---|
| Add or move after an anchor that was removed | Anchor's tombstone still gives its rank: place it there. No policy needed while the tombstone exists |
| Anchor unresolvable (tombstone purged) | Append at end (or require resync, J7) |
| Move of an item someone removed | Remove wins; the move is dropped |
| Remove of an already removed item | No-op |
| Two moves of the same item | Server order: later one wins |
| Two collaborators add the same track | Keep both by default; "no duplicates" is a per-playlist policy |
| Add when the playlist is at the cap | Reject with a specific error |

These are product decisions, vary by playlist type (personal, collaborative, editorial), and change over time, which is why they sit behind `ConflictPolicy` rather than inside handlers. Compare with topic 01: State would be the wrong pattern here, since a playlist has no lifecycle that changes which commands are legal.

**Offline add-then-move.** The move must name the item before the server has ever seen it. So item ids are generated by the client (UUIDs), and the server accepts them, scoped to the playlist. Server-assigned ids would force the client to wait for an acknowledgment between dependent edits, which is impossible offline.

#### J6. Applying an operation

**Serialisation.** `SELECT ... FOR UPDATE` on the playlist head row (section 4.1). Every writer needs the same exclusive things: the next revision number, a stable view of neighbouring ranks, and the item count. The transaction is a handful of indexed statements with no remote calls, a few milliseconds. Write rate per playlist is tiny even for busy collaborative lists, so the queue behind the lock is short; `lock_timeout` bounds the worst case and the client simply retries the same `opId`.

Topic 01 chose optimistic locking because a trip command is conditional on the state the caller observed, and the loser must re-evaluate. Here the operation is deliberately *not* conditional on the client's base revision; it is designed to apply to whatever the current state is. With no precondition to violate, optimistic retries would only redo work. An optimistic `UPDATE ... WHERE revision = :head` with retry is still correct if you prefer it.

**Retries.** `(playlist_id, client_op_id)` is unique in the op log. Under the head lock, a lookup finds a previous application and the service returns the current revision with `applied: false`. As a second line, the handlers are idempotent on their own terms: adding an item id that exists, or removing one that is gone, does nothing. That matters after the op log entry has aged out.

**The cap.** `item_count + n <= 10,000` is check-then-act, safe only because the head row lock makes the check and the insert atomic with respect to other writers. In the array design without a lock, two requests both read 9,999 and both append.

**ORM cost.** Loading the collection to add one element materialises 10,000 entities (snapshots for dirty checking, megabytes of heap, a large result set) to insert one row, and tempts Hibernate into rewriting an `@OrderColumn`. Use targeted SQL: one index probe for the gap, one insert. (Persistence-context bloat and N+1: topic 09.)

#### J7. [Staff] Weeks-old offline edits

**What to retain:**
- **Tombstones** of removed items, so an operation that says "after item x" or "move item x" can still be interpreted.
- **The op log**, so the returning client can be sent the 2,000 operations it missed (or told to refetch) and so its own retried operations are recognised.
- The **oldest retained revision** per playlist, as the boundary.

**How long.** At least the maximum time a client can legitimately be away with pending edits. Offline listening already forces a check-in within 30 days, so 45 days is a defensible window.

**Cost.** If a quarter of 150 million daily operations are removes: about 37 million tombstones a day, 45 days, around 120 bytes each: roughly 200 GB in total. The op log at about 300 bytes per operation is 45 GB a day, about 2 TB for 45 days, some 16 GB per cluster. Both are modest. Bound them by purging tombstones in small batches by `removed_at` (partial index in section 2) and by time-partitioning the op log so old partitions are dropped rather than deleted row by row (same reasoning as the outbox in topic 01).

**Beyond the window.** The base revision is how the server knows an operation is too old: if `baseRevision` is below the oldest retained revision, references may have been purged and the op-id dedup record may be gone, so applying it could resurrect removed items or duplicate adds. Answer `409 RESYNC_REQUIRED`. The client fetches the current playlist and re-expresses what it safely can: pending adds are re-proposed (as new operations at the end), pending moves and removes of items that no longer exist are discarded, and the user is told that the playlist changed while they were away. Within the window, nothing is unresolvable; the worst outcome is "remove wins" on an item they tried to move, which the next sync shows.

### Database, transactions, and Kafka

#### K1. Sources of duplicates

| Source | Removed by |
|---|---|
| Client timed out but the server had accepted; client retries | `(user_id, play_id)` merge |
| App crashed after a successful upload, before deleting locally | merge |
| Device restored from a backup containing already-uploaded plays | merge (as long as it is inside the dedup window; A6 cut-off beyond) |
| Progress report and final report for one play (K3) | merge, with `max(ms_played)` |
| Gateway said RETRY for a send that later succeeded | merge |
| Producer retry after a lost broker acknowledgment | **idempotent producer** (within one producer session) |
| Consumer redelivery after a rebalance in the sink or stream job | sink's atomic commit (topic 12); stream dedup state |
| Operator replays a topic or re-runs a backfill | merge is idempotent; aggregation replaces |
| Cross-region mirror replays after failover | merge |
| Same play uploaded to two regions | merge (canonical table is global) |

The idempotent producer covers exactly one row. Kafka exactly-once processing (transactions, topic 08) covers consume-transform-produce inside Kafka, so it helps the stream job not double-emit, and nothing else. Every duplicate that originates on the device looks to Kafka like two distinct, valid messages. Only an application-level key removes them.

#### K2. "Just dedup in the stream"

**State size.** A 24-hour window holds 6.25 billion keys. At roughly 60 bytes each in an embedded store (user id, play id, timestamp, overhead): about 375 GB, spread over 256 partitions. Workable. Thirty days is 187 billion keys: about 11 TB of local state, plus a changelog topic of similar size.

**Operational consequences of 30 days:** restoring a lost instance's state from the changelog takes hours, during which its partitions do not process; rebalances move tens of gigabytes per task; compaction and disk I/O dominate the job; a schema change to the state means rebuilding all of it; and the retention is still a hard edge, so the play that arrives on day 31 is counted twice.

**Incrementing is wrong regardless.** `count += 1` is not idempotent: any replay, any reprocessing after a bug, any at-least-once hop downstream of the dedup step changes the answer, and the result cannot be recomputed or audited because the inputs that produced it are not pinned. Also, dedup-then-increment drops the second report for a play even when it is the one that makes the play qualify (K3).

**Where it belongs.** On the speed path: a 24-hour window removes the great majority of duplicates (most retries arrive within minutes) and is plenty for a display counter. The royalty path uses the batch merge.

#### K3. Dedup is a merge

First-one-wins outcomes:
- Progress (20 s) first, final (190 s) second: the stored play has 20 s, does not qualify. A genuine stream is not paid.
- Final first, progress second: 190 s, qualifies.

So the count depends on arrival order, which depends on network luck. Unacceptable.

**Rule.** Combine all reports for a `(user_id, play_id)` with a reducer that is:
- **Commutative** (order of arrival does not matter),
- **Associative** (grouping across batches and runs does not matter),
- **Idempotent** (seeing the same report twice does not matter).

Those three properties are exactly what make the result independent of duplication, reordering and batching. `max` has them; `sum` and `first` do not.

| Field | Rule |
|---|---|
| `ms_played` | `max` |
| `first_received_at` | `min` |
| Attribution fields (`effective_started_at`, `period`, country, product) | Taken from the earliest-received report, then frozen (K5) |
| Immutable facts (`track_id`, `started_at_device`, `device_seq`) | Must be equal across reports; a mismatch is flagged as corruption or tampering |
| `fraud_flag` | Logical OR, set by a later stage |

Qualification (`ms_played >= 30,000`) is evaluated **after** the merge, never per event. The client should also cap what it claims: `ms_played` beyond the track length is rejected at the gateway.

#### K4. Late plays and bucketing

**Raw data: bucket by arrival time.** An hour's bucket is sealed once the sink has passed that hour's offsets on every partition, and never changes again. Jobs can then say precisely which input they consumed ("raw hours up to H"), re-runs read identical data, and late events simply land in a later bucket. Bucketing raw data by event time means old buckets keep changing for 30 days, so nothing downstream can be pinned to an input. (How a streaming job reasons about completeness with watermarks is topic 18; how the sink commits files exactly once is topic 12.)

**Canonical table: partition by a value that is identical across every retry of a play.** That is the **device-recorded start date** (`dedup_day`), taken from the raw `started_at` exactly as the device stored it. It may be wrong as a time, but it is the same wrong value on every copy, so all copies of a play land in the same partition no matter when they arrive. The 28 March play arriving on 9 April and again on 10 April goes to partition `2026-03-28` both times; the merge for each run touches only the partitions that appear in its new input, and the second arrival matches the existing row.

Cost, stated honestly: each daily run still joins its late rows against the keys of every older day it touches (up to about 35). Keep that cheap by bucketing the table on `user_id` so the join is bucket-local, reading only the key columns for the match, and writing late rows for old days as small delta files that are compacted periodically. A wide-column key-value index on `(user_id, play_id)` with a TTL is the alternative if the lake merge becomes too expensive.

**What is recomputed.** `royalty_daily` for the touched `dedup_day` partitions, by overwriting those partitions from the canonical table. Idempotent because both steps are functions of state rather than deltas: the merge inserts-if-absent and takes `max`; the aggregate replaces. Running the job twice on the same sealed hours changes nothing.

#### K5. Device clocks

**Correction.** The upload carries the device's current clock (`deviceNow`). The server computes the device's offset as `received_at − deviceNow` and applies it: `effective_started_at = started_at_device + offset`. This fixes a clock that is consistently wrong, including one set to 1970, as long as it was not changed between the play and the upload. Sanity bounds: the result must not be after `received_at`, and not more than the maximum offline window (plus margin) before it. Outside those bounds the play is attributed to its arrival time and flagged.

**Why the corrected time cannot be a key.** It depends on `received_at` and network delay, so two uploads of the same play produce slightly different corrected times. Near midnight they could fall on different days, and a key or partition derived from it would split one play into two rows. Keys and partitions use only values the device stored once (`play_id`, raw `started_at`).

**Which month.** The period is derived from `effective_started_at` in UTC (one global convention; contracts may specify another, but it must be one), computed from the **earliest-received** report and then frozen in the canonical row. Later copies never change it. So the 23:59:50 play whose true time was 00:00:20 on 1 April belongs to April, every retry agrees, and no re-run moves it. If the first copy's correction was poor, the answer is stable anyway, which matters more than being right to the second.

**1970 or 2099.** The correction usually rescues these. For partitioning, an implausible raw date (say more than 400 days from arrival) is mapped to a single sentinel partition so that garbage dates do not create thousands of tiny partitions; the sentinel partition is small enough to dedup in full. A device whose clock jumps between retries could in principle straddle that threshold; the volume is negligible, and the invariant checks in K8 would show it.

#### K6. Period close and adjustments

**States.** `OPEN → CLOSING → CLOSED`, moved by the ledger service only, under optimistic versioning on `royalty_period`. `CLOSING` freezes the inputs: the batch tier finishes the merge for all raw hours up to the cut-off (month end + 7 days), runs fraud filtering, and reports the canonical table's **snapshot id**. `CLOSED` records `period_accounting(seq = 0, to_snapshot = S0)` and the statement lines computed at `S0`. There is no transition out of `CLOSED`.

**Reproducibility.** The statement is defined as "the aggregate query, at rule version V, over the canonical table as of snapshot S0". Table snapshots are immutable and retained for the audit period, so anyone can re-run it and get the same numbers. The statement lines in PostgreSQL are a materialisation of that, not the source of truth.

**A late March play arriving in April.** It is merged into the canonical table like any other row, in its `dedup_day` partition with `period = 2026-03`. Nothing about March's statement changes. When April closes, the ledger computes, for every closed source period, `aggregate(period, at current snapshot S1) − aggregate(period, at last accounted snapshot S0)`. Non-zero differences become statement lines on **April's** statement with `source_period = 2026-03`, and the accounted snapshot for March advances to `S1` in `period_accounting(seq = 1)`. The play is counted exactly once because it is absent at `S0` and present at `S1`, and the next adjustment starts from `S1`. Downward corrections (fraud, restatements) come out of the same subtraction as negative lines.

**Crash and re-run.** The loader's transaction (section 4.4) locks the source period, checks whether `to_snapshot` is already accounted, inserts the `period_accounting` row and all lines, and commits atomically. A crash before commit leaves nothing. A re-run after commit finds the snapshot already accounted and does nothing. The primary keys on `(source_period, seq)` and on the statement lines make a concurrent second loader fail rather than duplicate. Note that the lines are differences between two fixed snapshots, so recomputing them yields identical values; there is no running counter anywhere to drift.

#### K7. Playlist at the database

| Model | Insert at top of 10,000 items | Problems |
|---|---|---|
| One array column (`track_ids BIGINT[]` or JSON) | Rewrites the whole value, on the order of 100 KB or more, into WAL and replicas | Lost updates; no stable identity for duplicate tracks; no partial reads |
| Integer `position` per row | `UPDATE ... SET position = position + 1` on 10,000 rows: 10,000 new row versions, index churn, long row locks, a unique-constraint ordering headache | O(n) writes; positions are indices, so J5's ambiguity remains |
| Item rows with stable ids and fractional ranks | One index probe, one insert | Rank growth and occasional rebalancing (topic 09); tombstones to purge |

**Lost update in the array model, `READ COMMITTED`:** T1 reads `[A, B, C]`; T2 reads `[A, B, C]`; T1 writes `[A, B, C, D]` and commits; T2 writes `[A, B, C, E]` and commits. D is gone, with no error. `SELECT ... FOR UPDATE` or a version column fixes the lost update and nothing else: index-based operations are still misapplied (J5), and every edit still rewrites the whole value. (Isolation levels in depth: topic 05.)

**Serving an index-based public API.** Treat it as an adapter at the edge. A request carries `(snapshot_id, index, ...)`:
- If `snapshot_id` equals the head revision, translate indices to item ids by reading the ordered live items at those offsets, then submit ordinary id-based commands.
- If it is stale, reconstruct the order **as of that revision** and translate against it. Each stored op records what is needed to invert it (the previous rank of a moved item, the rank of a removed one), so the adapter undoes operations from head back to the snapshot in memory, bounded to a modest number (say 100).
- Beyond that bound, or without a snapshot id, answer `409` and make the caller refetch. Guessing is how the wrong track gets deleted.

The translated command then goes through the same executor, so both API styles share one conflict model.

#### K8. [Staff] Restatement and audit

**Correcting it.** The canonical table stores `ms_played`, not a precomputed "qualified" flag, so the rule can be re-evaluated. Fix the rule, bump `rule_version`, and recompute `royalty_daily` for the three affected days (replace).
- Two days in the open month: the next close simply uses the corrected aggregates.
- One day in a closed month: the adjustment mechanism handles it. The ledger computes the aggregate for that source period under the corrected rule and subtracts what was accounted; the negative differences appear as `RESTATEMENT` lines on the next statement, tagged with the source period, the old and new rule versions and a reason. The closed statement itself is untouched.

**What had to exist:** raw facts rather than derived flags; immutable raw buckets and retained table snapshots; qualification as versioned code applied at aggregation time; the rule version recorded on every aggregate and every accounting row; and adjustments as a first-class concept.

**For a disputing rights holder:** the March statement's snapshot id and rule version; the aggregate re-run at that snapshot producing the same figure; a breakdown by day, country and product; the count of plays excluded as duplicates, as under 30 seconds and as fraud; any later adjustment lines with their reasons; and lineage (which raw hours and which job run produced the snapshot). Per-user rows stay pseudonymised.

**Invariants checked continuously:**
1. **Conservation through the merge:** for each `dedup_day`, distinct `(user_id, play_id)` in raw equals rows in canonical. Fewer means loss in the merge; more means a key split.
2. **Ledger ties to the lake:** the sum of statement lines for a source period across all its accounting rows equals the qualified count at the last accounted snapshot.
3. **Device sequence gap rate** stays below the loss budget, per app version.
4. **Qualification ratio and the `ms_played` histogram around 30,000 ms** are stable per client version and day. A rule change that admits 29.5-second plays shows as a step in the ratio within hours.
5. **Speed-path and batch totals** for the same day differ by a small, stable fraction.

Alert on changes in these, and run them as a gate before a period may move from `CLOSING` to `CLOSED`.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| A collaborator's remove deletes the wrong track | Index-based operation applied to a list that has moved on | Commands that name item ids and anchors; op log with revisions |
| Offline "add then move" cannot be expressed | Server-assigned item ids | Client-generated item ids |
| Stale edit lands in the wrong place or resurrects a removed track | Reference to a deleted row | Tombstones retained for the offline window; `ConflictPolicy`; `RESYNC_REQUIRED` beyond it |
| Edit applied twice after a retry | No operation identity | Unique `(playlist_id, client_op_id)` plus idempotent handlers |
| Plays vanish at every deploy, no errors anywhere | 202 returned before the broker write; in-memory buffer | Acknowledge per play after `acks=all`; batching in the producer; graceful shutdown |
| Pods OOM after a network outage ends | Unbounded buffering of a reconnect herd | Semaphore admission, `429` with jittered `Retry-After`, client backoff |
| Device stuck re-uploading forever | All-or-nothing batch with one bad record | Per-play status; permanent rejects are dropped by the client |
| Stream counts inflated by offline uploads | Device-side duplicates; no stable id | Play id generated and persisted on the device; key `(user_id, play_id)` |
| Genuine streams not counted | "First report wins" with a short progress report first | Merge with `max(ms_played)`; qualify after merging |
| Counts change when a job is re-run | Incrementing | Recompute from the canonical table and replace partitions |
| Same play in two partitions | Key or partition derived from corrected or arrival time | Partition by the device-recorded date; freeze attribution from the first arrival |
| Closed statement needs changing | Late plays, fraud, rule bug | Close against a snapshot; adjustments as snapshot differences on the next statement |
| 30-day dedup state store unmanageable | Stateful streaming used for an audit-grade, long-window job | Batch merge for royalties; 24 h streaming dedup for the public counter only |
