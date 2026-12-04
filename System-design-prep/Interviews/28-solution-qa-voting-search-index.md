# 28 — Solution: Q&A Voting and Search Indexing (Quora)

Staff-level reference guide for `28-problem-qa-voting-search-index.md`. Question IDs (A1, J1, K1, ...) match the problem sheet. Examples use Elasticsearch 8.x terms; OpenSearch has the same concepts with small naming differences. Check setting names and defaults against the version you run.

**The one-paragraph answer:** The database is the only system of record and the search index is a disposable projection. No request thread ever writes to the index. Change data capture on the base tables produces thin "document X may have changed" events keyed by document id; a single indexer refetches the current state from the primaries, assembles the denormalised document, and writes it with an external version derived from the source rows, so a stale write can never replace a newer one. Deletes are versioned tombstone documents, not physical deletes. Bulk responses are inspected per item; rejections slow the consumer down instead of being retried in a storm. Scores reach the index only when they cross a ranking bucket. A new mapping is rolled out by building a second index from the database behind aliases while live writes go to both, then swapping the read alias atomically. Search results are hydrated from the database at serving time, which hides whatever staleness remains.

---

## 1. High-level design

```
   Web / mobile
        |
        v
 +----------------+      votes, edits, posts        +---------------------------+
 | Content / Vote |-------------------------------->| PostgreSQL content shards  |
 | services       |    one local tx per write       | (by question_id):          |
 | (Spring Boot)  |                                  | question, answer, vote,    |
 +---+--------+---+                                  | answer_stats               |
     |        |                                      +-------------+-------------+
     |        | page reads                           | PostgreSQL user DB: users |
     |        v                                      +-------------+-------------+
     |   +---------+                                               | WAL (Debezium, see 01)
     |   | Redis   |  per-answer bodies, ranked id lists,          v
     |   | cache   |  counters (see 21)                 +----------------------+
     |   +---------+                                    | Kafka: cdc.<table>   |
     |                                                  +----------+-----------+
     | search queries                                              v
     v                                                  +----------------------+
 +----------------+                                     | Change router        |
 | Search service |                                     | row change -> doc ids|
 | query -> ids   |                                     +---+--------------+---+
 | hydrate + drop |                                         |              |
 | deleted        |                          search.reindex.live   search.reindex.bulk
 +---+--------+---+                          (key = doc id)        (fan-outs, backfill,
     |        |                                         |           repair)
     |        | hydrate by id (cache, then DB)          v              v
     |        +-------------------------------> +---------------------------+
     |                                          | Indexer (batch consumer)  |
     v                                          | dedupe ids -> refetch from|
 +--------------------------------+   bulk,     | primaries -> build doc -> |
 | Search cluster                 |<------------| bulk with external version|
 | aliases: answers_read/_write   |  versioned  +---------------------------+
 | questions_read/_write          |
 | answers_v6 (96 shards, 1 repl) |      Reconciler: compares (id, version) in DB vs index,
 | 3 dedicated master nodes       |      emits repair requests to the bulk lane
 +--------------------------------+
```

### Write flow (an edit, a delete, a vote)

1. The service commits one local transaction on the content shard. Edits bump `answer.version`. Deletes set `deleted_at` and bump the version. Votes upsert the `vote` row and record a delta (K1).
2. Debezium publishes the row change to `cdc.<table>` (mechanics in topic 01).
3. The **change router** maps each row change to the affected document ids and produces thin requests `{docType, docId}` keyed by document id: ordinary changes to `search.reindex.live`, fan-outs (author rename) to `search.reindex.bulk`.
4. The **indexer** polls a batch, removes duplicate ids, reads the current rows for those ids from the primaries in one statement per shard, builds each document, computes its version from the source rows, and sends one bulk request per target index.
5. It inspects every bulk item: version conflicts count as success, rejections are retried with backoff, malformed documents go to a dead-letter topic. Only then are offsets committed.
6. Vote deltas are aggregated into `answer_stats` every few seconds (topic 21). The stats row version changes only when the answer's **rank bucket** changes, and only that produces a reindex request.

### Read flow

1. **Question page**: never touches the search cluster. Ranked answer ids come from Redis (rebuilt from `answer_stats`), bodies from the per-answer cache or the content shard, counters from the counter cache.
2. **Search**: the search service queries `questions_read` or `answers_read` for ids and highlights, with a `deleted: false` filter.
3. It **hydrates** the top results by id from the cache or database, drops any that the database says are deleted or hidden, and renders author names and counts from the hydrated data, not from the index.

---

## 2. Low-level design

### API contracts

```
PUT /v1/answers/{answerId}/vote
Body: { "value": 1 }                    # 1, -1, or 0 (retract); naturally idempotent
200:  { "answerId": 88121, "myVote": 1, "upvotes": 1532, "downvotes": 41 }   # counts may lag by seconds

PATCH /v1/answers/{answerId}
Headers: If-Match: "<version>"
Body: { "body": "..." }
200:  { "answerId": 88121, "version": 9 }

DELETE /v1/answers/{answerId}           # soft delete
204

GET /v1/search?q=...&type=question|answer&cursor=...
200:  { "results": [ { "type": "answer", "answerId": 88121, "questionId": 5510,
                       "questionTitle": "...", "snippet": "...<em>...</em>...",
                       "author": { "id": 77, "name": "..." }, "upvotes": 1532 } ],
        "nextCursor": "..." }
```

Thin reindex request on `search.reindex.live` / `search.reindex.bulk` (key = `docType:docId`):

```json
{ "docType": "answer", "docId": 88121, "cause": "answer.updated", "sourceVersion": 9, "requestedAt": "..." }
```

`sourceVersion` is the version of the row that triggered the request. It is a lower bound for the refetch (K7), not the document version.

### Schemas (PostgreSQL)

```sql
-- Content shards, sharded by question_id (a question and its answers, votes, stats are co-located).
CREATE TABLE question (
    question_id  BIGINT PRIMARY KEY,
    author_id    BIGINT       NOT NULL,
    title        VARCHAR(300) NOT NULL,
    topic_ids    BIGINT[]     NOT NULL DEFAULT '{}',
    version      BIGINT       NOT NULL DEFAULT 1,      -- bumped on every change, including topic changes
    deleted_at   TIMESTAMPTZ,
    created_at   TIMESTAMPTZ  NOT NULL,
    updated_at   TIMESTAMPTZ  NOT NULL
);

CREATE TABLE answer (
    answer_id    BIGINT PRIMARY KEY,                   -- question shard bits embedded in the id
    question_id  BIGINT      NOT NULL,                 -- immutable
    author_id    BIGINT      NOT NULL,                 -- immutable
    body         TEXT        NOT NULL,
    version      BIGINT      NOT NULL DEFAULT 1,       -- optimistic lock and index version component
    deleted_at   TIMESTAMPTZ,                          -- soft delete; the row is never removed
    created_at   TIMESTAMPTZ NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);
CREATE INDEX ix_answer_question ON answer (question_id) WHERE deleted_at IS NULL;
CREATE INDEX ix_answer_author   ON answer (author_id, answer_id);       -- per-shard; used by fan-out and profile pages

-- One vote per user per answer, enforced by the primary key.
CREATE TABLE vote (
    answer_id   BIGINT      NOT NULL,
    user_id     BIGINT      NOT NULL,
    value       SMALLINT    NOT NULL CHECK (value IN (-1, 0, 1)),      -- 0 = retracted
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (answer_id, user_id)
);

-- Aggregated by the counter pipeline (topic 21), not by the request thread.
CREATE TABLE answer_stats (
    answer_id    BIGINT PRIMARY KEY,
    upvotes      BIGINT   NOT NULL DEFAULT 0,
    downvotes    BIGINT   NOT NULL DEFAULT 0,
    rank_bucket  SMALLINT NOT NULL DEFAULT 1,          -- quantised quality score, 1..100
    version      BIGINT   NOT NULL DEFAULT 1           -- bumped ONLY when rank_bucket changes
);

-- User database (separate cluster).
CREATE TABLE users (
    user_id       BIGINT PRIMARY KEY,
    display_name  VARCHAR(80) NOT NULL,
    version       BIGINT      NOT NULL DEFAULT 1,
    deactivated_at TIMESTAMPTZ
);
```

### Index mapping and aliases

```json
PUT answers_v6
{
  "settings": {
    "number_of_shards": 96,
    "number_of_replicas": 1,
    "refresh_interval": "5s"
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "answer_id":      { "type": "long" },
      "question_id":    { "type": "long" },
      "question_title": { "type": "text", "analyzer": "english" },
      "body":           { "type": "text", "analyzer": "english" },
      "author_id":      { "type": "long" },
      "author_name":    { "type": "text" },
      "topic_ids":      { "type": "long" },
      "rank_score":     { "type": "rank_feature" },
      "deleted":        { "type": "boolean" },
      "created_at":     { "type": "date" }
    }
  },
  "aliases": { "answers_read": {}, "answers_write": {} }
}
```

`dynamic: strict` makes an unexpected field a per-document error instead of a silent mapping change. Readers and writers use only the aliases.

### Key classes: CQRS and a single index writer

```java
/** Command side: owns transactions on the system of record. Knows nothing about search. */
public interface AnswerCommands {
    AnswerView edit(long answerId, long expectedVersion, String body);
    void delete(long answerId, Actor actor);
}

/** Query side for search: returns ids, then hydrates from the system of record. */
public interface ContentSearch {
    SearchPage search(SearchQuery query);
}

/** The ONLY component allowed to write to the search cluster. */
public interface DocumentSource<D extends SearchDoc> {
    String docType();
    /** Current state for these ids, read from primaries. Missing ids are returned as tombstones. */
    List<D> load(Collection<Long> ids);
}

public record AnswerDoc(long answerId, long questionId, String questionTitle, String body,
                        long authorId, String authorName, List<Long> topicIds,
                        int rankScore, boolean deleted, Instant createdAt,
                        long version) implements SearchDoc {      // version = sum of source row versions (K3)
    @Override public String id() { return Long.toString(answerId); }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| System of record | PostgreSQL, sharded by `question_id` | Transactions for votes and edits; a question page is a single-shard read | **Search engine as the primary store**: no transactions, near-real-time visibility, and a mapping change would put the only copy of the data at risk |
| Full-text search | Elasticsearch / OpenSearch | Inverted index, analyzers, relevance scoring, highlighting at 3,000 queries/s | **PostgreSQL full-text (`tsvector` + GIN)**: reasonable to a few tens of millions of rows on one node, but no scatter-gather across shards, weaker relevance tooling, and query load would land on the write path's database. **`LIKE '%term%'`**: a sequential scan |
| Change propagation | CDC on base tables, thin events, refetch | Captures every write path; ordering mistakes cannot leave old content in the index | **Dual write**: diverges (J1). **Outbox with full document**: must be remembered by every write path and embeds state that may be stale by the time it is applied (J6) |
| Stale-write protection | External versioning from source row versions | The index itself rejects older writes regardless of arrival order | **Relying on Kafka partition order**: broken by retries, re-snapshots, repartitioning, and two lanes (K3). **Timestamps as versions**: clock skew and equal timestamps |
| Deletes | Tombstone documents (`deleted: true`), purged later | A delete carries a version forever, so a late write cannot resurrect the document | **Physical delete**: the engine forgets the delete's version after a short window (K4) |
| Score in the index | Quantised `rank_score` updated only on bucket change | Index churn proportional to ranking changes, not to votes | **Reindex per vote**: 3,000 whole-document rewrites per second for no visible change. **Partial-update API**: incompatible with external versioning (K2) |
| Reindexing | New index from the database behind aliases, live writes to both | Mapping changes with no downtime and an instant rollback | **In-place mapping change**: impossible for analyzers and field types. **`_reindex` from the old index**: copies whatever drift the old index has; acceptable only for pure mapping changes with a complete `_source` |
| Page cache | Redis: per-answer values, ranked id lists, separate counters | Stable data cached once; volatile data invalidated cheaply | **One blob per page**: every vote invalidates 300 KB (J5) |

---

## 4. Production code and configuration

### 4.1 Vote write: uniqueness and an atomic previous value

```java
@Component
class VoteWriter {
    private final JdbcClient jdbc;            // routed to the answer's shard
    private final VoteDeltaOutbox deltas;      // same-transaction outbox row; aggregation is topic 21

    /** @return the delta applied to the answer's net score (0 if nothing changed). */
    @Transactional(timeout = 2)
    public VoteChange cast(long answerId, long userId, int newValue) {
        // First vote: the primary key decides. A concurrent duplicate blocks here, then inserts 0 rows.
        int inserted = jdbc.sql("""
                INSERT INTO vote (answer_id, user_id, value) VALUES (:a, :u, :v)
                ON CONFLICT (answer_id, user_id) DO NOTHING
                """).param("a", answerId).param("u", userId).param("v", newValue).update();

        int previous;
        if (inserted == 1) {
            previous = 0;
        } else {
            // Existing vote: lock the row, read the old value and write the new one in ONE statement.
            previous = jdbc.sql("""
                    UPDATE vote v
                       SET value = :v, updated_at = now()
                      FROM (SELECT answer_id, user_id, value AS old_value
                              FROM vote
                             WHERE answer_id = :a AND user_id = :u
                               FOR UPDATE) p
                     WHERE v.answer_id = p.answer_id AND v.user_id = p.user_id
                    RETURNING p.old_value
                    """).param("a", answerId).param("u", userId).param("v", newValue)
                    .query(Integer.class).single();
        }
        if (previous == newValue) return VoteChange.none();          // double tap, retry, replay

        VoteChange change = VoteChange.of(previous, newValue);       // up/down deltas
        deltas.record(answerId, change);                             // committed atomically with the vote
        return change;
    }
}
```

`VoteChange.of(-1, 1)` yields upvotes +1 and downvotes -1; `of(0, 1)` yields upvotes +1; `of(1, 0)` yields upvotes -1. The request thread never touches `answer_stats`.

### 4.2 Assembling the document and its version

```java
@Component
class AnswerDocumentSource implements DocumentSource<AnswerDoc> {
    private final ShardedJdbc content;        // primaries
    private final JdbcClient users;           // user DB primary

    @Override public String docType() { return "answer"; }

    @Override
    public List<AnswerDoc> load(Collection<Long> ids) {
        // One statement per shard: answer, question, and stats come from a single snapshot.
        List<AnswerRow> rows = content.queryByShard(ids, """
                SELECT a.answer_id, a.question_id, a.author_id, a.body, a.created_at,
                       (a.deleted_at IS NOT NULL OR q.deleted_at IS NOT NULL) AS deleted,
                       q.title, q.topic_ids,
                       COALESCE(s.rank_bucket, 1) AS rank_bucket,
                       a.version AS a_ver, q.version AS q_ver, COALESCE(s.version, 0) AS s_ver
                  FROM answer a
                  JOIN question q ON q.question_id = a.question_id
                  LEFT JOIN answer_stats s ON s.answer_id = a.answer_id
                 WHERE a.answer_id = ANY(:ids)
                """, AnswerRow.class);

        Map<Long, UserRow> authors = loadUsers(rows.stream().map(AnswerRow::authorId).collect(toSet()));

        return rows.stream().map(r -> {
            UserRow u = authors.get(r.authorId());
            boolean deleted = r.deleted() || u == null || u.deactivated();
            long version = r.aVer() + r.qVer() + r.sVer() + (u == null ? 0 : u.version());
            return deleted
                    ? AnswerDoc.tombstone(r.answerId(), r.questionId(), version)   // no body, deleted=true
                    : new AnswerDoc(r.answerId(), r.questionId(), r.title(), r.body(), r.authorId(),
                                    u.displayName(), r.topicIds(), r.rankBucket(), false, r.createdAt(), version);
        }).toList();
    }
}
```

Rows are soft-deleted, never removed, so every id resolves and every version component keeps increasing.

### 4.3 The indexer: dedupe, refetch, bulk, inspect every item

```java
@Component
class ReindexListener {
    private final Map<String, DocumentSource<?>> sources;
    private final VersionedBulkWriter writer;

    @KafkaListener(topics = {"search.reindex.live"}, groupId = "search-indexer-live",
                   containerFactory = "batchFactory")
    public void onBatch(List<ConsumerRecord<String, ReindexRequest>> records) {
        Map<String, Set<Long>> idsByType = new HashMap<>();                 // duplicates collapse here
        for (var r : records)
            idsByType.computeIfAbsent(r.value().docType(), t -> new LinkedHashSet<>()).add(r.value().docId());

        idsByType.forEach((type, ids) -> writer.write(type, sources.get(type).load(ids)));
        // Returning normally commits the batch's offsets. Any exception redelivers the whole batch,
        // which is safe: writes are versioned, so a replay is a set of harmless conflicts.
    }
}

@Component
class VersionedBulkWriter {
    private static final long MAX_BULK_BYTES = 8L * 1024 * 1024;
    private final ElasticsearchClient es;
    private final IndexTargets targets;            // write aliases; two entries during a reindex (K6)
    private final PoisonDocPublisher poison;       // dead-letter topic, see topic 04
    private final DocSizer sizer;

    public void write(String docType, List<? extends SearchDoc> docs) {
        for (String index : targets.writeIndicesFor(docType)) {
            for (List<? extends SearchDoc> chunk : sizer.chunkByBytes(docs, MAX_BULK_BYTES)) {
                writeChunk(index, chunk);
            }
        }
    }

    private void writeChunk(String index, List<? extends SearchDoc> chunk) {
        List<? extends SearchDoc> pending = chunk;
        for (int attempt = 0; !pending.isEmpty(); attempt++) {
            if (attempt == 6) throw new IndexBackpressureException(index, pending.size());  // batch is redelivered
            if (attempt > 0) Backoff.sleepJittered(attempt, 200, 10_000);                    // 200 ms .. 10 s

            BulkResponse resp;
            try {
                BulkRequest.Builder bulk = new BulkRequest.Builder();
                for (SearchDoc d : pending) {
                    bulk.operations(op -> op.index(i -> i
                            .index(index).id(d.id())
                            .version(d.version()).versionType(VersionType.External)
                            .document(d)));
                }
                resp = es.bulk(bulk.build());
            } catch (IOException | ElasticsearchException e) {                 // whole request failed
                continue;                                                      // retry the same set
            }
            if (!resp.errors()) return;

            List<SearchDoc> retry = new ArrayList<>();
            List<BulkResponseItem> items = resp.items();                       // same order as the request
            for (int i = 0; i < items.size(); i++) {
                BulkResponseItem item = items.get(i);
                if (item.error() == null) continue;
                switch (item.status()) {
                    case 409 -> { /* index already holds this or a newer version: success */ }
                    case 429, 502, 503, 504 -> retry.add(pending.get(i));
                    default -> poison.publish(index, pending.get(i), item.error().reason());   // 400: mapping, parse
                }
            }
            pending = retry;
        }
    }
}
```

### 4.4 Consumer configuration

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 500
      properties:
        max.poll.interval.ms: 120000        # worst case: 6 attempts, about 30 s of backoff, plus request timeouts
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    listener:
      type: batch
      ack-mode: batch
      concurrency: 6                        # this number IS the bound on concurrent bulk requests
```

The live and bulk lanes run as separate consumer groups with separate concurrency, so a fan-out cannot consume the live lane's indexing capacity. Rebalance behaviour and poll-interval reasoning are in topic 01.

### 4.5 Reindex: settings, backfill, and the swap

```json
PUT answers_v7/_settings
{ "index": { "refresh_interval": "-1", "number_of_replicas": 0 } }
```

```java
/** Backfill from the system of record: keyset pagination, byte-capped bulks, throttled. */
void backfillShard(int shard, long resumeAfterId) {
    long lastId = resumeAfterId;
    while (true) {
        List<Long> ids = content.onReplica(shard).sql("""
                SELECT answer_id FROM answer WHERE answer_id > :last ORDER BY answer_id LIMIT 2000
                """).param("last", lastId).query(Long.class).list();
        if (ids.isEmpty()) return;
        rateLimiter.acquire(ids.size());                         // e.g. 5,000 docs/s across all workers
        writer.writeTo("answers_v7", answerSource.load(ids));    // same builder, same version rule
        lastId = ids.getLast();
        checkpoints.save(shard, lastId);                         // restartable
    }
}
```

```json
PUT answers_v7/_settings
{ "index": { "refresh_interval": "5s", "number_of_replicas": 1 } }

POST _aliases
{ "actions": [
    { "remove": { "index": "answers_v6", "alias": "answers_read" } },
    { "add":    { "index": "answers_v7", "alias": "answers_read" } }
] }
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Index layout

**Two indices**, questions and answers, because the access patterns differ. 80% of queries are title searches against a small corpus; mixing them with answers would make every title query scan 3 TB of segments.

- **Questions:** 225 GB today. At a target of 30–40 GB per shard, 8 primary shards. A title query costs 8 shard requests; 2,400 queries/s x 8 = about 19,000 shard requests/s.
- **Answers:** 3.0 TB today. 96 primary shards gives about 31 GB each. An answer query fans out to all 96: 600 queries/s x 96 = about 58,000 shard requests/s, so answer search is the expensive path and deserves its own node capacity and tighter timeouts.
- **Replicas:** 1 replica doubles storage (6.5 TB total) and gives read capacity and node-loss tolerance. Add replicas for query throughput, not shards.

**Year 3:** answers reach about 830 million documents, about 5 TB, 52 GB per shard — the top of the comfortable range, where recovery and merges get slow. The primary shard count is fixed when an index is created (split and shrink exist but have constraints), so growth is handled by the same reindex procedure as a mapping change (K6). This is the argument for making reindexing routine instead of over-sharding to 400 shards today, which would multiply the fan-out cost of every query now.

**Custom routing by `question_id`:** it would let "search within this question" hit one shard and co-locate a question's answers, but global full-text search still has to query every shard, and popular questions with thousands of answers skew shard sizes. Not worth it here; default routing by document id.

#### A2. What goes in the document

The rule: **index what is searched or ranked on; hydrate what is merely displayed; keep volatile data out.**

| Field | Decision | Reason |
|---|---|---|
| Answer body | Index | Searched |
| Question title | Denormalise into the answer document | Searched together with the body; changes rarely |
| Author display name | Denormalise for matching only | Users search "answers by X". Changes rarely, but each change fans out (K5). Display comes from hydration, so a stale name is never shown |
| Author credential, avatar | Hydrate | Display only |
| Topic names | Do **not** denormalise; store `topic_ids` | A topic rename would touch millions of documents (K5). Resolve the query's topic to an id first, then filter by id |
| Vote counts | Hydrate | Display only, changes constantly |
| Quality score | Index, quantised | Used for ranking inside the engine, but only at bucket granularity (K2) |

Every denormalised field is a fan-out obligation and a term in the document's version (K3). Each one should be justified by a query.

#### A3. Single points of failure

| Component | Failure effect | How you notice | Mitigation |
|---|---|---|---|
| CDC connector | Writes succeed, index stops changing. **Silent**: search keeps answering, with old data | End-to-end freshness probe: write a canary document every minute and measure time until searchable; alert on commit-to-searchable lag | Connector restart from stored position; replication-slot guard (01) |
| Change router | Same as above | Consumer lag on `cdc.*` | Stateless, several instances |
| Indexer | Lag grows on the reindex topics | Lag in seconds per lane | Stateless; versioned writes make redelivery safe |
| Bulk item failures ignored | Slow, **silent** drift | Reconciler drift rate (K8); dead-letter topic size | Per-item handling (J2) |
| Search master nodes | No index creation, alias changes, or shard allocation; with lost quorum the cluster stops | Cluster health, master elections | 3 dedicated master-eligible nodes across zones |
| A data node | Shards go yellow; red if a primary and its replica are both lost | Cluster health | 1+ replicas, zone-aware allocation |
| Search cluster as a whole | Search unavailable; writes to the database unaffected | Query error rate | Hydration means no other feature depends on it; degraded search mode (A7) |
| Primaries used for refetch | Indexing stalls for that shard | Refetch error rate | Normal database failover; indexing resumes and converges |

The Staff-level point is the two silent rows. A projection can be wrong without any error anywhere, so you need a measurement that compares it with the source: a freshness probe for lag and a reconciler for content.

#### A4. Consistency

- **Posting an answer and searching for it immediately:** do not fix it in the index. Search is near-real-time: a document is searchable only after the next refresh, and the pipeline adds a few seconds. Forcing a refresh per write is expensive and still would not cover pipeline lag. The author sees their answer on the question page and their profile, both served from the database. State the 10-second objective and move on.
- **A deleted answer still in results:** this one is fixed, and not by making the pipeline faster. The search service **hydrates** results from the database (through the cache) and drops anything deleted, hidden, or belonging to a deactivated author. A stale index can then only cost a result slot, never show removed content. Over-fetch a few results to refill dropped slots. For takedowns, also write the id to a small "suppressed ids" set in Redis that the search service checks first, which covers the cache TTL as well (K4).

The principle: the index decides **which ids are candidates**; the system of record decides **what may be shown**.

#### A5. Latency versus throughput

| Setting | Effect | Cost |
|---|---|---|
| `refresh_interval` | Longer interval means fewer, larger segments and cheaper indexing | Freshness. 5 s fits a 10 s objective; `-1` during a bulk load |
| Bulk request size | Larger batches amortise overhead | Coordinating-node memory; larger retries on rejection. Aim for 5–15 MB, sized by bytes |
| Replica count | More query capacity and safety | Every write is executed on each replica too. 0 during a backfill, restored before the swap |
| Number of concurrent bulk requests | Throughput up to the write thread pool's capacity | Beyond that, rejections (J3) |
| Translog durability | Asynchronous fsync raises throughput | A node crash can lose the last few seconds of acknowledged writes. Acceptable only because the pipeline can replay; keep the default for the live index |
| Merge activity | Fewer segments mean faster queries | Merging competes for I/O and CPU with queries |

**Why indexing hurts query p99:** every update writes a new copy of the document and marks the old one deleted; refreshes create small segments; merges rewrite them. Queries run against more segments with more deleted documents, the filesystem cache is churned by newly written files, and caches tied to segments are invalidated. This is why score updates must be coalesced (K2), why fan-outs and backfills are rate-limited, and why a backfill goes to a separate index that is not serving queries.

#### A6. Viral question

Naive behaviour per layer, at 2,000 votes/s and 5,000 views/s on one question:

| Layer | Naive | Result | Protection |
|---|---|---|---|
| Vote table | Insert/update per vote | Fine: 2,000 single-row writes/s on distinct rows | Primary key per (answer, user) |
| Counters | `UPDATE answer_stats SET upvotes = upvotes + 1` in the request | A few hot rows serialise every voter; lock queues, pool pressure | Deltas aggregated asynchronously and flushed every few seconds (topic 21) |
| Score | Recomputed and written per vote | Same hot rows | Computed at flush time |
| Page cache | One blob per question, invalidated on every change | 2,000 invalidations/s against 5,000 reads/s: effectively no cache, and each miss rebuilds 300 KB | Split stable from volatile data (J5); request coalescing on rebuild (06) |
| Search index | Reindex each answer on each vote | The top 10 answers are rewritten 200 times a second each, for no visible ranking change | Reindex only on rank-bucket change; duplicate ids collapse in each poll batch |

The two that matter most are the asynchronous counter aggregation and the bucket rule. With them, a viral question produces perhaps a few dozen index writes per minute.

#### A7. [Staff] Losing the search cluster

**Rebuild arithmetic.** 650 million documents. At 5,000 documents/s sustained (limited by cluster indexing capacity and by read load on the database): 650M / 5,000 = 130,000 s = about 36 hours. At 20,000/s with replicas disabled and refresh off: about 9 hours, plus restoring replicas (copying 3 TB) and warming. A day or more without search is the default outcome.

**What users get meanwhile.** Because nothing but search depends on the cluster, the site stays up. Degraded search options: title-prefix lookup against a small question-title store kept elsewhere; or rebuild the **questions** index first (150 million small documents, about 2 hours at 20,000/s) since it serves 80% of queries, then answers newest-and-highest-ranked first.

**Built in advance:**
1. **Snapshots** to object storage every few hours. Restore takes hours limited by network and disk, not by indexing.
2. **Replay to close the gap.** After restoring a snapshot taken at time T, the index is missing changes since T. Reset the indexer's consumer group to offsets at T minus a margin and replay; versioned writes make over-replay harmless. This requires reindex-topic retention longer than the snapshot interval (for example 72 hours against 6-hour snapshots).
3. **Reconciler pass** (K8) afterwards to catch anything neither covered.
4. **A second cluster** in another zone or region fed by its own indexer consumer group (independent of the first cluster's health), if the business needs minutes instead of hours. Cross-cluster replication also works, but replicates a logical corruption along with the data; an independently indexed cluster does not.
5. **Upgrade discipline:** snapshot before every upgrade, upgrade the standby first.
6. **A rehearsed full backfill.** The reindex procedure in K6 is the same machinery; running it a few times a year for mapping changes keeps the rebuild path working and its duration known.

### Java, Spring Boot, and concurrency

#### J1. The dual write

**Interleavings of the original code:**

| What happens | Result |
|---|---|
| Index call succeeds, then the transaction fails to commit (optimistic lock, constraint, connection loss) | Index shows an edit the database never accepted |
| Index call times out but actually succeeded; exception rolls the transaction back | Same |
| Index call fails; exception propagates | The user's edit is rolled back because **search** is unhealthy. Requirement 4 violated |
| Index call fails and is caught and logged | Database updated, index stale forever |
| Process dies between the index call and commit | Index ahead of the database |

**With `AFTER_COMMIT` and an async indexer:** the phantom case disappears, but two problems remain.
1. **Loss.** A crash, a full executor queue, or a search outage between commit and the index call drops the update. Nothing retries it; nothing even records that it was owed.
2. **Ordering.** Edit A commits version 8 at t=0; edit B commits version 9 at t=5 ms. Each schedules its own index call on a thread pool. B's call runs first; A's call was delayed by a GC pause or a slow connection and lands second. The index now holds version 8 and no further event will correct it. The database serialised the edits; the two HTTP calls were never ordered by anything.

**Beyond consistency:** the original holds a database connection and row locks across a network call to another system (the pool-exhaustion mechanism of topic 01, J1); it couples write latency to search latency; and it only covers this one code path — moderator tools, batch jobs, and manual fixes do not go through it.

**Fix:** remove the index call from the service entirely. The index learns about changes from the database's own log (J6), and writes are versioned (K3).

#### J2. The bulk response

The bulk API returns **HTTP 200 for the request as a whole** even when individual operations fail. The response carries an `errors` flag and one result per operation, in request order, each with its own status. A client that only checks for an exception acknowledges documents that were never written. Under load this is exactly when it happens — a rejection affects some items of a batch, not the batch.

| Item status | Meaning here | Action |
|---|---|---|
| 409 version conflict | The index already holds this version or a newer one | **Success.** Do not retry, do not log as an error; count it as a metric |
| 429 rejected | The node's write queue is full | Retry **those items** after backoff; this is the cluster asking you to slow down |
| 503 (and other transient 5xx) | Shard temporarily unavailable (relocation, primary election) | Retry with backoff |
| 400 mapping/parse error | This document can never be indexed with this mapping (unexpected field under strict mapping, bad date, oversized term) | Do not retry. Send to a dead-letter topic with the reason, alert, continue (topic 04). Otherwise one document blocks its partition forever |

**Why 409 is success:** with external versioning, a write is accepted only if its version is greater than the stored one. A conflict therefore means "a newer or equal state is already there", which is the desired end state. Replays, redeliveries after a rebalance, a backfill meeting a live write, and two lanes racing all end in conflicts, and that is what makes the pipeline idempotent. A sudden jump in the conflict rate is still worth a dashboard: it usually indicates a replay.

Also check the failure of the whole request (connection error, timeout, HTTP 413, 5xx from a proxy): retry all of it. A timeout is an unknown outcome, and versioned writes make the blind retry safe.

#### J3. Backpressure

**What happens with unlimited concurrency and early commits:**
- **Cluster:** each data node has a bounded write thread pool and queue. Offered 20,000 docs/s against 6,000 of capacity, queues fill and items are rejected with 429. Indexing pressure also raises heap use on coordinating nodes, and search latency suffers (A5).
- **Indexer heap:** records pulled from Kafka at 20,000/s wait in memory as serialized bulk requests and retry queues. The backlog grows by 14,000 documents/s until `OutOfMemoryError`.
- **Correctness:** offsets were committed at hand-off. When the process dies, everything in memory is gone and Kafka will not redeliver it. Combined with J2, the index is now missing an unknown set of documents.

**Flow control design:**
- **The bound is the consumer.** Each listener thread processes one batch synchronously: poll, refetch, bulk, inspect, and only then return, which commits. In-flight work is at most `concurrency x max.poll.records` documents, a fixed and small amount of memory.
- **What slows down is the poll loop.** When the cluster rejects, the thread backs off and does not poll; lag accumulates in Kafka, which is the right place for a backlog. Keep the worst-case batch time under `max.poll.interval.ms` (topic 01, K6); when the cluster is clearly unhealthy, pause the container instead of cycling through failed batches.
- **Offsets are committed after every item of the batch is in a terminal state** (written, conflicted, or dead-lettered).
- **Concurrency is set from the cluster's capacity**, not from the consumer's appetite: a handful of concurrent bulk requests per target index, tuned by watching the rejection rate. An adaptive version lowers concurrency on rejections and raises it slowly on success.
- **Lag collapses by itself:** requests are thin and keyed by document id, so a backlog with many requests for the same document becomes one write per batch. A compacted topic takes this further for long backlogs (compaction only applies to closed segments, so it helps hours-long lag, not seconds).

**Immediate retries** re-offer the same load to a queue that is already full, add the retried items to the incoming ones, and keep the cluster saturated — a retry storm. Use exponential backoff with jitter, retry only the rejected items, cap attempts, and then fail the batch so the consumer backs off as a whole.

#### J4. Memory

- **`OutOfMemoryError`:** 10,000 JPA entities with `TEXT` bodies are all materialised and tracked by the persistence context with snapshots for dirty checking (the mechanism is covered in topic 09). Answers average a few KB but some are hundreds of KB; a page that happens to contain many long answers needs several times its raw size in heap, then again as documents, then again as the serialized bulk request.
- **HTTP 413:** batching by count ignores size. 10,000 documents with long bodies exceed the cluster's maximum HTTP request size (100 MB by default in Elasticsearch). Batch size must be defined in bytes.
- **Slowing down as `page` grows:** `OFFSET n` makes the database produce and discard `n` rows first. Page 40,000 reads 400 million index entries to return 10,000. It is also unstable: rows inserted or deleted during the run shift pages, so rows are skipped or repeated.

**Rewrite:**
- **Keyset pagination** on the primary key: `WHERE answer_id > :last ORDER BY answer_id LIMIT 2000`. Constant cost per page, restartable from a checkpoint, immune to concurrent inserts (section 4.5).
- **No entities:** `JdbcClient` rows mapped to records, or a stateless session; nothing accumulates between pages.
- **Byte-capped bulks:** accumulate documents until about 8 MB, then send; a single oversized document goes alone (and bodies above a sane limit are truncated for indexing).
- **Throttle** to a documents-per-second budget shared across workers so the backfill cannot starve live indexing or overload replicas.
- **Read from replicas** for the id scan; the builder itself follows the K7 rule.

#### J5. Cache serialization cost

**The default serializer.** `RedisTemplate` defaults to JDK serialization. It is slow, produces large payloads (class descriptors travel with the data), breaks existing cache entries when a class changes shape, and deserializing bytes from a shared store with Java serialization is a well-known remote-code-execution risk. JSON with embedded type information is safer but still expensive for a 300 KB object graph.

**Why the hit ratio is worst on popular questions.** The blob contains vote counts. Popular questions receive votes constantly, every vote invalidates (or should invalidate) the entire blob, and the next reader rebuilds and re-serializes 300 KB of mostly unchanged text. The data that changes most often is welded to the data that is most expensive to rebuild.

**Redesign:**
1. **Split by volatility.**
   - Per-answer immutable-ish content: `answer:{id}:v{version}` → body, author id. The version in the key means an edit simply writes a new key; nothing is invalidated and stale reads are impossible. Long TTL.
   - Ranked list per question: `q:{id}:answers` → list of `(answerId, version)`; rewritten only when the ranking order or membership changes.
   - Counters: separate keys updated by the counter pipeline (topic 21); read with one multi-get.
   - Author cards: `user:{id}`, shared by every page.
2. **Encode compactly.** A schema-based binary format (Protocol Buffers or similar) for bodies, compressed above a size threshold; explicit schemas survive deployments. A page read becomes one list read plus two pipelined multi-gets.
3. **Avoid deserializing at all for hot items.** A small in-process cache (Caffeine, bounded by weight) of already-deserialized immutable answer objects for the most-viewed questions; the versioned key makes it safe without invalidation.
4. **Measure allocation,** not just CPU: bytes allocated per request before and after; the old design allocated on the order of a megabyte per page view.

Stampede protection on rebuild is topic 06; invalidation races are topic 16.

#### J6. Pattern selection

| Option | Captures every write path | Ordering safety | Document freshness | Verdict |
|---|---|---|---|---|
| (a) Dual write | No | None | Whatever the request thread saw | Rejected (J1) |
| (b) Outbox with full document | Only paths that remember to write the outbox | Needs a version; the embedded state is from one transaction's view | A document built from four rows is stale as soon as any of the other three changes; the author's rename has to regenerate 12,000 outbox documents inside a transaction | Good for single-aggregate events (topic 01), poor for denormalised documents |
| (c) CDC on base tables, thin events, refetch | **Yes** — the log sees ORM writes, batch jobs, and manual SQL alike | Events carry no state to be stale; the indexer always reads current state and versions the write | As fresh as the read | **Chosen** |

Why (c) fits search: the document is a **join**. An event-carried snapshot of one row cannot build it, and applying partial updates from several streams in arbitrary order is where lost fields come from. With thin events, order and duplication stop mattering: any event for document X causes "rebuild X from the truth", and the result is the same whichever event arrived first. The cost is a read per indexed document, which at about 100–700 documents/s is negligible.

**CQRS boundary.** Commands and all read-your-own-writes queries go to the system of record: the question page, "my answers", vote state, edit forms, permission checks. The search cluster answers exactly one kind of question — "which ids match this text, best first" — and its answer is treated as a hint to be hydrated. Never read a document from the index in order to modify it or to make a correctness decision; `_source` is a copy of unknown age.

**[Staff] The raw-SQL batch job.** With (a) and (b) the index never hears about it. With (c) the updates appear in the WAL, the router maps the changed `users` rows to documents, and the fan-out lane processes them — provided the job bumps `users.version`. That is the remaining discipline: version columns must be maintained by a database trigger or a platform-level convention, not by each code path, because the version is what the index trusts.

### Database, transactions, and Kafka

#### K1. Vote uniqueness and deltas

**Constraint:** `PRIMARY KEY (answer_id, user_id)` on `vote`. Uniqueness is enforced by the database, so no race in application code can create two votes.

**How read-then-write double-counts.** Both double-tap requests run `SELECT value ...`, both see no row, both conclude "previous = 0, delta = +1". The first inserts. The second's insert (with an upsert) blocks on the unique index, then updates the same row to the same value. One vote row, **two +1 deltas**: the count is permanently one too high. The same happens for down-to-up switches processed concurrently with a retry.

**Atomic version** (section 4.1):
1. `INSERT ... ON CONFLICT DO NOTHING`. Exactly one of the concurrent requests inserts a row and knows the previous value was 0.
2. Otherwise a single `UPDATE ... FROM (SELECT ... FOR UPDATE) RETURNING old_value`: the row lock serialises concurrent changes, and the old value is read under that lock in the same statement that writes the new one. At `READ COMMITTED`, a statement that waited for the lock re-reads the latest committed row version before proceeding. (PostgreSQL 18 adds `OLD`/`NEW` in `RETURNING`, which simplifies this; verify on your version.)
3. If previous equals new, emit nothing. The second tap sees previous = 1, new = 1, delta = 0.

The delta is written to an outbox row in the same transaction (topic 01), so the vote and its delta commit or fail together. Aggregation into `answer_stats` is topic 21. Because votes are the truth, counts can always be recomputed from them by a repair job.

**Why retraction is `value = 0`, not a delete:** the row keeps the previous-value logic uniform (always an update after the first vote), preserves an audit trail for abuse detection, gives CDC a normal update event, and avoids delete-then-reinsert races on the unique index.

#### K2. Ranking score updates

**Cost of updating one field.** Lucene segments are immutable. Any change to a document — including a partial update of one number — fetches the stored source, applies the change, indexes the **entire document again** into a new segment, and marks the old copy deleted. A vote would re-analyse a 6 KB answer body to change an integer. Deleted copies accumulate until merges remove them, and merges compete with queries (A5).

**Not rewriting the index 3,000 times a second:**
1. **Aggregate first.** Vote deltas are flushed to `answer_stats` every few seconds per answer (topic 21): 3,000 votes/s on a skewed set of answers becomes a few hundred row updates per second.
2. **Quantise.** Ranking does not need exact counts. Map the quality score (for example a Wilson lower bound on the upvote ratio) into about 100 buckets. `answer_stats.version` is bumped **only when the bucket changes**. An answer going from 15,300 to 15,301 upvotes does not move; an answer going from 2 to 3 does. Most votes land on already-popular answers, where buckets are wide in absolute terms.
3. **Collapse in the pipeline.** Thin requests keyed by document id are deduplicated within each batch.
4. **Accept a looser objective** for score freshness (1 minute) than for content (10 seconds).

Net effect: index writes caused by votes drop from thousands per second to tens.

**Partial updates plus external versioning.** The update API works with the engine's internal versioning and does not accept an external version. Mixing the two means: a score update bumps the internal version without regard to the content version scheme; a subsequent content write with external version N may be rejected or accepted based on a number that no longer means anything; and a partial update that arrives for a document the content pipeline has not created yet fails or creates a fragment. It also puts **two writers** on one document, each overwriting the other's read-modify-write. Rule: one writer per index, and that writer always writes the whole document from the source of truth. The stats row is simply one more input to the document and one more term in its version.

**[Staff] Keeping the score out of the index.** If scores must be fresh to the second, or personalised, use two-phase ranking: the engine returns the top few hundred candidates by text relevance (with a coarse static quality prior), and the search service re-ranks them using current scores from Redis or a feature store. Cost: an extra lookup per query and a ceiling on quality, since a great answer outside the candidate set cannot be rescued. Benefit: zero index churn from votes. The quantised field in the index is the middle ground and is enough for this problem.

#### K3. Stale writes winning

**How an old state arrives after a new one, even with keyed partitions:**
1. Redelivery after a rebalance: a slow consumer that lost its partition completes an old bulk after the new owner wrote newer data (topic 01, K3).
2. Two lanes: a fan-out request on the bulk lane read state before a live edit, and its write lands after.
3. Backfill or repair jobs writing concurrently with live indexing.
4. Dead-letter redrive hours later.
5. Connector re-snapshot replaying old row images.
6. Events from different source tables (answers, users) on different topics and partitions: no mutual order.
7. Refetch from a lagging replica (K7).
8. Partition count change on the reindex topic.

**The guard: let the index reject stale writes.** Every write carries `version_type=external` and a version computed from the source. The engine accepts it only if it is greater than the stored version. Order of arrival stops mattering; the highest version wins.

**The version for a multi-source document.** The document is built from four rows whose versions each only increase: `answer.version`, `question.version`, `answer_stats.version`, `users.version`. Use their **sum**.

- Any change to any contributing row increases the sum, so a newer state always has a strictly larger version.
- The fully current state is the component-wise maximum of every state ever read, so it has the uniquely largest sum: once the build that reads the final state arrives, nothing older can displace it.
- Every change produces an event, and the build triggered by that event starts after the change committed. So a build that sees the final state is guaranteed to happen.

Conditions that make this sound, and that you should state: the set of contributing rows is fixed for the life of the document (an answer's question and author never change); rows are soft-deleted, never removed and re-created; versions are maintained on every write path; and the three content-shard rows are read in one statement, so they come from one snapshot. Sets that vary — a question's topics — must not contribute versions; that is another reason topic names are not denormalised (A2), and a topic-set change bumps `question.version` instead.

Alternatives: a dedicated per-document `index_seq` column bumped by triggers on every contributing change (cleaner semantics, extra write on fan-outs), or a commit position from the database log (only comparable within one database, so it fails for documents spanning two). Wall-clock timestamps are not acceptable: clocks skew across hosts and two changes can share a millisecond.

#### K4. Deletes

**How the answer came back.** The delete was sent as a physical delete with an external version. The engine keeps the version of a deleted document only for a limited time (`index.gc_deletes`, 60 seconds by default). After that it has no memory of the document. An hour later a stale index request arrived — a dead-letter redrive, a backfill page read before the delete, a replayed event — carrying an older version. With nothing to compare against, the engine accepted it as a new document.

**Deletes that cannot be undone:**
- **Tombstone documents.** A delete is an ordinary versioned index operation that replaces the document with a minimal one: `deleted: true`, no body. Its version is the sum of source versions, which the soft-delete bump made larger than any earlier state. The tombstone stays in the index, so every later stale write is compared against it and rejected.
- Queries filter `deleted: false` (a cached filter, effectively free).
- The **source rows are soft-deleted too**, so a refetch of that id always returns "deleted" with a high version instead of "not found", and any path that rebuilds the document rebuilds the tombstone.
- **Purge** tombstones physically after a period longer than every replay horizon (topic retention, dead-letter retention, backfill duration) — for example 30 days — or simply let the next full reindex skip them.

**Takedown "effectively immediately":** do not rely on the pipeline.
1. Serving-time hydration drops deleted content regardless of index state (A4).
2. The delete path also adds the id to a **suppression set** in Redis with a TTL longer than the worst-case indexing lag; the search service filters result ids against it before hydration. This covers cached hydration data as well.
3. The reindex request for a takedown goes on the live lane at once, and for legal takedowns the pipeline can additionally issue a forced refresh, which is affordable at that volume.

Removal from the search page is then bounded by one Redis write, while the index catches up within its normal objective. Highlights and snippets come from the index, so the result must be dropped, not just re-rendered.

#### K5. Denormalisation fan-out

**Author rename (12,000 answers).** The router sees one `users` change and must request a rebuild of every answer by that author. It finds them with `SELECT answer_id FROM answer WHERE author_id = :id` on each content shard (the per-shard `(author_id, answer_id)` index), paging by keyset, and emits 12,000 thin requests. Each rebuild picks up the new name and a higher version (the user's version rose).

**Keeping ordinary edits fast.** If those 12,000 requests share a topic with live edits, an edit can sit behind them. So:
- Fan-out requests go to **`search.reindex.bulk`**, consumed by a separate consumer group with its own, lower concurrency and a rate limit. The live lane keeps its capacity and its 10-second objective.
- The router does not expand the fan-out inline while holding up the CDC stream; it records a fan-out job (author id, cursor) and a worker expands it in pages. A 5-million-answer celebrity then cannot stall routing.
- Versioned writes make the two lanes safe to interleave: if a live edit to one of those answers is indexed first, the fan-out's rebuild reads the same or newer state; whichever version is highest wins.
- Because the author's name is displayed from hydration (A2), users never see the old name in results during the minutes the fan-out takes. Only matching on the new name lags.

`_update_by_query` with a script would avoid refetching, but it is a second writer using internal versioning (K2) and it races with live writes. Stay with rebuild-from-source.

**Topic rename (2 million questions)** should never have been a fan-out. Documents store `topic_ids`; the topic's name lives in a small topics index and in the database. A search for a topic name resolves to an id first, then filters. The rename is one document update. The general test before denormalising a field: multiply how often it changes by how many documents embed it.

#### K6. Reindex without downtime

**Aliases.** Applications never name a physical index. `answers_read` and `answers_write` both point to `answers_v6`.

**Procedure:**
1. **Create `answers_v7`** with the new mapping and the shard count sized for the next three years (A1). Set `refresh_interval: -1` and `number_of_replicas: 0` for the load.
2. **Start dual indexing.** Flip configuration so the indexer writes every document to both indices (`IndexTargets.writeIndicesFor` returns two entries; section 4.3). Do this **before** the backfill starts, so every change from this moment reaches v7.
3. **Backfill v7 from the database**, by primary-key ranges per shard with checkpoints (section 4.5), using the same document builder and the same version rule as live indexing.
4. **Why the two cannot overwrite each other incorrectly:** both write with external versions derived from source rows. If a live edit reaches v7 first, the backfill's older copy gets a 409 and is dropped. If the backfill writes first, the live write has a higher version and replaces it. Equal versions mean identical state.
5. **Finish the load:** restore `refresh_interval`, add replicas, wait for green, optionally force-merge down to a reasonable segment count while it is still not serving.
6. **Verify:**
   - Document counts per shard range against the database (excluding and including tombstones).
   - Sampled document comparison between database-built documents and v7.
   - **Shadow queries:** replay a sample of production queries against both indices; compare top-10 overlap (expected to differ where the analyzer change intends it to), zero-result rate, and latency percentiles.
   - Reconciler run against v7 (K8).
7. **Swap the read alias** in a single `_aliases` request with remove and add actions; it is atomic, so no query sees zero or two indices. Optionally shift a percentage of traffic first by having the search service choose the alias per request.
8. **Rollback window.** Keep dual indexing for days. Rollback is the reverse alias swap, instant, onto an index that is fully current. Only then stop writing to v6 and delete it.

**Sourcing from the database versus `_reindex` from v6.** `_reindex` copies stored `_source` through the new mapping. It is faster to set up, and correct only if the document shape is unchanged, `_source` is complete, and v6 has no drift. It also loads the serving cluster with a scroll over the live index. Building from the database repairs drift as a side effect and exercises the disaster-recovery path (A7).

**Where a delete can be lost.** With physical deletes: the backfill reads answer 42 at 10:00:00; the answer is deleted at 10:00:01 and the live pipeline issues a delete to v7, where the document does not exist yet (a no-op whose version is forgotten after the tombstone window); the backfill's bulk containing answer 42 arrives minutes later and creates it. The new index now contains a deleted answer. With **tombstone documents** this cannot happen: the delete is an indexed document with a higher version, and the backfill's write is rejected. If you inherit a design with physical deletes, compensate with a post-backfill pass that re-requests every id deleted since the backfill began.

**Other failure cases to mention:** disk watermarks (two full copies of the index need the space); the backfill starving live indexing (rate limit, separate lane); a node loss during the load with zero replicas (restart from checkpoints — acceptable for a non-serving index); and forgetting to restore replicas before the swap.

#### K7. Refetching from where?

**Replica behind the event.** The event says answer 42 reached version 7; the replica returns 6. Indexing that would write a stale document, and no later event may come to correct it. The request carries `sourceVersion` for this reason: if the fetched row's version is lower, the read is too old. Retry after a short delay, or re-enqueue the request with a small delay, or fall back to the primary. Never index and move on.

**Why that is insufficient across two databases.** The check covers only the row that triggered the event. Consider an answer at version 5 edited to 6 while its author's row goes from 2 to 3:
- Build X is triggered by the answer edit. Its content read is fresh (answer = 6), but the user replica is lagging: user = 2. Sum 8.
- Build Y is triggered by the rename. Its user read is fresh (user = 3), but the content replica is lagging: answer = 5. Sum 8.

Each passed its own check. Both have the same version; the first to arrive wins and the other gets a conflict. The index holds a document that is stale in one component, the true state has sum 9, and **no further event is coming**. The convergence argument in K3 needs every build to read state at least as new as the change that triggered it in *all* components.

**Choice:** read from **primaries**. The load is small — a few hundred primary-key lookups per second in steady state, batched by shard — and it removes the whole class of problem. Backfills and fan-out *scans* (finding ids) can use replicas, because the subsequent document build still reads primaries, and backfill writes that are slightly old are corrected by live events anyway. If primaries must be protected during a full rebuild, read from replicas for the backfill only and rely on dual indexing plus a final reconciler pass. A causal-consistency token (wait until the replica has replayed past the event's log position) also works within one database, at the cost of plumbing the position through the router.

#### K8. [Staff] Proving convergence

**Measuring drift.**
- **Freshness probe:** a synthetic document updated every minute; measure commit-to-searchable time through the real pipeline. This catches a stalled pipeline in a minute.
- **Reconciler:** continuously walks the corpus in primary-key order. For each range it reads `(id, computed version, deleted)` from the database and `(id, _version, deleted)` from the index (point-in-time search with `search_after`, sorted by id, fetching no source). Three kinds of difference: missing in the index, index version lower than the database's, present in the index but not in the database. Rows changed in the last minute are skipped to avoid flagging normal lag.
- **Metrics:** drift rate (mismatches per million compared) and age of the oldest mismatch. A full pass over 650 million documents at 20,000 comparisons/s takes about 9 hours; a faster pass over recently updated rows runs every few minutes.

**Repair.** The reconciler does not write to the index. It emits ordinary thin requests on the bulk lane; the single indexer rebuilds those documents. One writer, one code path, versioned and idempotent.

**Bounding it.** Objectives: content lag p99 under 10 s; drift rate under 1 per million; no mismatch older than one reconciliation cycle. Alert on the trend. A non-zero steady drift rate means a write path is not bumping versions or a class of bulk failure is being dropped — treat it as a bug, not as noise for the reconciler to mop up.

**The re-snapshot flood.** 650 million row images arrive on the CDC topics. Without protection, live edits queue behind them for a day or more.
1. **Classify at the router.** Debezium marks snapshot records in the event's source metadata. The router sends snapshot-derived requests to the bulk lane (or drops them outright if the index is known to be healthy — a snapshot contains no new information) and only streaming changes to the live lane.
2. **Separate lanes and budgets** (K5): the live consumer group's capacity is untouched; the bulk lane is rate-limited to what the cluster can absorb without hurting query latency.
3. **The CDC topics themselves** are still shared: the router must get through the snapshot records. It is a cheap, stateless mapper, so scale it out, and where the connector allows, send snapshot output to a separate topic so live changes are never behind it.
4. **Cheap no-ops:** for the bulk lane, compare the database version with the indexed version first (a multi-get of versions, no source) and skip the build when they match. Almost all of the 650 million requests end there.
5. **Collapse:** thin keyed requests deduplicate within batches and, on a compacted bulk topic, across the backlog.

The live lane's lag stays within its objective throughout, which is the property to demonstrate in a game-day: trigger a re-snapshot in staging and watch the freshness probe.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Index shows edits the database rejected, or misses edits | Dual write from the request path | CDC-driven indexer; no index writes from services |
| Old version of a document in the index after a newer one | Async indexing with no ordering; redelivery; two lanes; lagging replica | External versioning from source row versions; refetch from primaries |
| Bulk call "succeeded" but documents are missing | Per-item failures ignored (HTTP 200 with `errors: true`) | Inspect every item: 409 success, 429/503 retry with backoff, 400 dead-letter |
| Indexer OOM and cluster rejections during catch-up | Unbounded async bulk; offsets committed at hand-off | Synchronous batch per consumer thread; commit after all items are terminal; backlog stays in Kafka |
| Deleted answer reappears | Physical delete; engine forgot the delete version; late stale write | Versioned tombstone documents; soft-deleted source rows; hydrate and suppress at serving time |
| Search slows down during vote storms | Whole-document rewrite per vote; merge pressure | Aggregate, quantise into rank buckets, reindex on bucket change only |
| Score updates and content updates clobber each other | Partial-update API mixed with external versioning; two writers | One writer per index; always write the full document |
| Vote count drifts upward | Read-then-write delta under concurrency | Primary key plus old value read under the row lock in one statement |
| Ordinary edits delayed for minutes | Fan-out or re-snapshot sharing the live lane | Separate bulk lane with its own consumers and rate limit |
| Mapping change needs "maintenance window" | Applications address a physical index | Aliases; build v2 from the database with dual indexing; atomic alias swap; keep v1 for rollback |
| Backfill OOM, 413, and slows over time | Entities and count-based batches; `OFFSET` paging | Keyset pagination, plain rows, byte-capped bulks |
| Page cache useless on popular questions | Volatile counters inside a large cached blob; heavy serialization | Split by volatility; versioned per-answer keys; compact binary encoding |
