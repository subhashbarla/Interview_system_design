# 37 — Solution: Reviews, Ratings and Geo Search (Yelp)

Staff-level reference guide for `37-problem-reviews-geo-search.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** This is a read-dominated system (4,500:1) with a tiny, correctness-sensitive write path, so split it: a small relational write model for reviews and rating histograms, and separate read models (search index, cached business pages) fed by events. A review is accepted after a cheap synchronous rule chain and published only after an asynchronous chain scores it; each decision carries the ruleset version and the content version it judged. The rating is a five-bucket histogram updated **in the same transaction** as the review's status change, with the delta derived from the row's before-image under a lock, which makes replays and reordering harmless. Geo search uses the search engine's native geo-point index with an exact distance filter; bulk re-scoring runs on its own throttled lane and its rating changes are coalesced before they reach the index.

None of the code, SQL or configuration below has been compiled or run.

---

## 1. High-level design

```
                       Mobile / Web clients
                               |
                    +----------+-----------+
                    |  CDN + API Gateway   |
                    +--+--------+-------+--+
                       |        |       |
             +---------+  +-----+----+  +-----------------+
             v            v          |                    v
      +-------------+ +-------------+|          +--------------------+
      | Search API  | | Business    ||          | Review API (write) |
      | (stateless) | | Page API    ||          | sync chain: rules, |
      +------+------+ +------+------+|          | rate limits, dedup |
             |               |       |          +----+----------+----+
             v               v       |               |          |
      +-------------+ +-------------+|        Redis counters    | one local tx:
      | OpenSearch  | | Redis page  ||        (velocity)        | review + outbox
      | geo + text  | | cache + own ||                          v
      | 3 primaries | | review read ||          +-------------------------------+
      | x 4 copies  | | from primary|+--------->| PostgreSQL: review,           |
      +------^------+ +------^------+           | business_rating, outbox       |
             |               |                  | primary + 2 replicas          |
             |               |                  +---------------+---------------+
             |               |                                  | CDC (topic 01)
             |               |                                  v
             |        +------+-------------------------------------------------+
             |        | Kafka                                                  |
             |        |  review.submitted   (live lane, key = business_id)     |
             |        |  review.rescore     (bulk lane, key = business_id)     |
             |        |  moderation.decisions (key = business_id)              |
             |        |  rating.changed     (key = business_id, compacted)     |
             |        +---+-----------------+------------------+---------------+
             |            |                 |                  |
             |            v                 v                  v
             |   +----------------+ +----------------+ +---------------------+
             |   | Moderation     | | Moderation     | | Decision applier    |
             |   | workers (live) | | workers (bulk, | | (Review service):   |
             |   | async chain    | | batched,       | | status + histogram  |
             |   +-------+--------+ | rate-limited)  | | in one transaction  |
             |           |          +-------+--------+ +---------------------+
             |           +---- model fleet, reputation graph, image classifier
             |
      +------+--------------------+
      | Projectors: rating.changed|
      | -> search doc (coalesced) |
      | -> Redis page cache       |
      +---------------------------+
```

### Write flow (submit a review)

1. `POST /v1/reviews` with an `Idempotency-Key`. The **synchronous chain** runs in the request thread: schema and length checks, per-user and per-business velocity counters in Redis, duplicate-text hash, banned-content rules. Budget 50 ms, no calls to slow services.
2. Hard reject returns 422. Otherwise one transaction inserts the review as `PENDING` and an outbox row. Respond 201 with `status: PENDING`.
3. CDC publishes `review.submitted`. A live moderation worker runs the **asynchronous chain** (spam model, reputation graph, image classifier in parallel, each with a budget and a failure mode) and emits a decision to `moderation.decisions`.
4. The decision applier, in one transaction: lock the review row, discard the decision if stale, update status, apply the histogram delta to `business_rating`, write outbox rows (`rating.changed` with absolute values).
5. Projectors update the search document's rating fields and evict the cached business page.

### Read flows

- **Search:** Search API builds one query (text + geo filter + filters + scoring function) against the search cluster, then hydrates the top 20 from the page cache.
- **Business page:** Redis document (profile, histogram, first page of reviews); on a miss, read a replica. If the viewer has a review for this business, it is read from the **primary** and merged in, so they always see their own review and its status.

---

## 2. Low-level design

### API contracts

```
POST /v1/reviews
Headers: Idempotency-Key: <uuid>
Body:    { "businessId": 88121, "stars": 4, "body": "Great tonkotsu, slow service." }
201:     { "reviewId": 9112233, "status": "PENDING", "contentVersion": 1 }
409:     { "code": "ALREADY_REVIEWED", "reviewId": 9001122 }     # one live review per user per business
422:     { "code": "REJECTED", "reason": "LINK_SPAM" }
429:     { "code": "POSTING_PAUSED", "retryAfterSeconds": 3600 } # unusual-activity pause (A7)

PUT  /v1/reviews/{id}       { "stars": 3, "body": "...", "expectedContentVersion": 1 }
DELETE /v1/reviews/{id}

GET /v1/businesses/{id}     -> profile, rating { "average": 4.3, "count": 1204, "histogram": [12,30,95,410,657],
                               "version": 5521 }, reviews page 1
GET /v1/businesses/{id}/reviews?after=<cursor>&limit=20      # keyset pagination

GET /v1/search?q=ramen&lat=40.7306&lng=-73.9866&radius=2000&openNow=true&sort=best&limit=20
GET /v1/search/map?q=ramen&top=40.76&left=-74.02&bottom=40.70&right=-73.95&zoom=13
```

Events:

```json
// moderation.decisions (key = businessId)
{ "reviewId": 9112233, "businessId": 88121, "contentVersion": 1,
  "rulesetVersion": 42, "source": "MODEL", "status": "PUBLISHED",
  "signals": {"spam": 0.07, "reputation": 0.81}, "decidedAt": "..." }

// rating.changed (key = businessId; absolute state, so latest wins)
{ "businessId": 88121, "version": 5521, "histogram": [12,30,95,410,657] }
```

### Schemas (PostgreSQL)

```sql
CREATE TABLE review (
    review_id        BIGINT       PRIMARY KEY,
    business_id      BIGINT       NOT NULL,
    user_id          BIGINT       NOT NULL,
    stars            SMALLINT     NOT NULL CHECK (stars BETWEEN 1 AND 5),
    body             TEXT         NOT NULL,
    status           VARCHAR(16)  NOT NULL,            -- PENDING | PUBLISHED | NOT_RECOMMENDED | REMOVED
    content_version  INT          NOT NULL DEFAULT 1,  -- bumped when the user edits stars or body
    ruleset_version  INT          NOT NULL DEFAULT 0,  -- moderation ruleset that produced the status
    decided_by       VARCHAR(8)   NOT NULL DEFAULT 'NONE',  -- NONE | MODEL | HUMAN
    created_at       TIMESTAMPTZ  NOT NULL,
    updated_at       TIMESTAMPTZ  NOT NULL
);

-- One live review per user per business.
CREATE UNIQUE INDEX ux_review_user_business ON review (user_id, business_id)
    WHERE status <> 'REMOVED';

-- Business page feed, keyset-paginated; stars included so a per-business recount can be index-only.
CREATE INDEX ix_review_business_feed ON review (business_id, created_at DESC, review_id DESC)
    INCLUDE (stars) WHERE status = 'PUBLISHED';

-- "My reviews".
CREATE INDEX ix_review_user ON review (user_id, created_at DESC);

-- Sweeper for reviews stuck in PENDING (J3).
CREATE INDEX ix_review_pending ON review (created_at) WHERE status = 'PENDING';

CREATE TABLE business_rating (
    business_id  BIGINT PRIMARY KEY,
    c1 INT NOT NULL DEFAULT 0 CHECK (c1 >= 0),
    c2 INT NOT NULL DEFAULT 0 CHECK (c2 >= 0),
    c3 INT NOT NULL DEFAULT 0 CHECK (c3 >= 0),
    c4 INT NOT NULL DEFAULT 0 CHECK (c4 >= 0),
    c5 INT NOT NULL DEFAULT 0 CHECK (c5 >= 0),
    version      BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- average = (c1 + 2*c2 + 3*c3 + 4*c4 + 5*c5) / (c1+c2+c3+c4+c5), computed on read.
```

Outbox table as in topic 01.

Search document (OpenSearch/Elasticsearch mapping, abridged):

```json
{ "mappings": { "properties": {
    "name":           { "type": "text" },
    "categories":     { "type": "keyword" },
    "location":       { "type": "geo_point" },
    "price":          { "type": "byte" },
    "review_count":   { "type": "integer" },
    "rating":         { "type": "half_float" },
    "bayes_rating":   { "type": "half_float" },
    "rating_version": { "type": "long" },
    "tz":             { "type": "keyword" }
} } }
```

### Key classes: two-tier Chain of Responsibility

```java
public sealed interface Verdict {
    record Pass() implements Verdict {}
    record Reject(String reason) implements Verdict {}             // hard stop: never publish
    record Hold(String reason) implements Verdict {}               // accept, keep PENDING, re-evaluate later
    record Signal(String name, double score) implements Verdict {} // contributes to the combined decision
}

public enum Tier { SYNC, ASYNC }

/** What the chain assumes when a handler throws or exceeds its budget. */
public enum OnFailure {
    FAIL_OPEN  { Verdict verdict(String h) { return new Verdict.Pass(); } },
    FAIL_HOLD  { Verdict verdict(String h) { return new Verdict.Hold(h + "_UNAVAILABLE"); } };
    abstract Verdict verdict(String handlerName);
}

public interface ModerationHandler {
    String name();
    Tier tier();
    int order();
    Duration budget();
    OnFailure onFailure();
    Verdict evaluate(ReviewContext ctx);            // ctx: review snapshot, author, business, contentVersion
}

/** Immutable, versioned set of handlers plus thresholds. The version is stamped on every decision. */
public record Ruleset(int version, List<ModerationHandler> sync, List<ModerationHandler> async,
                      DecisionPolicy policy) {}

@Component
public class SyncModerationChain {
    private final RulesetProvider rulesets;

    /** Runs in the request thread. Sequential, short-circuits on the first Reject. */
    public Verdict run(ReviewContext ctx) {
        long deadline = System.nanoTime() + Duration.ofMillis(50).toNanos();
        Verdict worst = new Verdict.Pass();
        for (ModerationHandler h : rulesets.current().sync()) {
            if (System.nanoTime() > deadline) return new Verdict.Hold("SYNC_BUDGET_EXHAUSTED");
            Verdict v;
            try { v = h.evaluate(ctx); }
            catch (RuntimeException e) { v = h.onFailure().verdict(h.name()); }
            if (v instanceof Verdict.Reject) return v;
            if (v instanceof Verdict.Hold) worst = v;      // keep going: a later handler may still Reject
        }
        return worst;
    }
}
```

`DecisionPolicy` turns the collected verdicts into a status: any `Reject` gives `REMOVED`; any `Hold` leaves `PENDING`; otherwise the weighted signals against thresholds give `PUBLISHED` or `NOT_RECOMMENDED`.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Review store | One PostgreSQL cluster (primary, 2 replicas), not sharded | 1 TB and 10 writes/s fit one primary comfortably; status change and histogram update share one ACID transaction | **Sharding now**: operational cost with no load to justify it (A2). **Cassandra**: fine for the feed, but the histogram would need counters or lightweight transactions and loses the single-transaction guarantee. **Document store**: reviews embedded in a business document hit document-size limits on popular businesses |
| Rating aggregate | Five-bucket histogram row, delta applied in the review's transaction | Exact, cheap to read, immune to replays and reordering | **`AVG()` on read**: an index scan per page view at 15,000/s. **Stored average**: cannot be updated without the count, and rounding accumulates. **Event-driven counter**: at-least-once delivery makes `+1` drift (K1) |
| Geo + text search | OpenSearch/Elasticsearch `geo_point` (BKD tree) with a scoring function | One query combines text relevance, geo filter, structured filters and ranking at 8,000 QPS | **PostGIS only**: excellent geo, weaker full-text ranking and harder to scale to this QPS on the transactional database. **Hand-rolled geohash on a B-tree**: works for "nearest N" but pushes text and ranking into the application. **In-memory quadtree per node**: 8M points fit in a few hundred MB, but filters and text search still need another engine |
| Moderation hand-off | Kafka with separate live and bulk topics | Durable queue; replay; independent throttling of re-runs | **`@Async` executor**: queue lives in heap, lost on restart, no backpressure (J3). **Database queue (`SKIP LOCKED`)**: adequate for the live lane's 10/s; rejected because the bulk lane needs 5,000/s and replay |
| Async fan-out | Virtual threads plus per-dependency semaphores | Cheap blocking I/O with explicit concurrency limits | **Platform thread pool per dependency**: fine, more tuning. **`CompletableFuture.orTimeout` alone**: does not stop the underlying call (J4) |
| Page cache | Redis, versioned by `rating.version` | 15,000 page reads/s without touching PostgreSQL | **Replica reads only**: 15,000/s of multi-row reads on replicas that also serve reconciliation and feeds |
| Velocity counters | Redis `INCR` with expiry | Sub-millisecond rate signals for the synchronous chain | **PostgreSQL counts**: a query per submission on the hot path, and slower under a burst |

---

## 4. Production code and configuration

### 4.1 Decision applier: status and histogram in one transaction, idempotent by state

```java
@Component
class ModerationDecisionListener {
    private final DecisionApplier applier;

    // Key = business_id, so one business's decisions are applied serially by one thread.
    @KafkaListener(topics = "moderation.decisions", groupId = "review-decision-applier", concurrency = "8")
    public void onDecision(ModerationDecision d) {
        applier.apply(d);
    }
}

@Component
class DecisionApplier {
    private final JdbcClient jdbc;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)
    public Outcome apply(ModerationDecision d) {
        // 1. Lock the review row. Everything below reasons about this before-image.
        ReviewRow r = jdbc.sql("""
                SELECT review_id, business_id, stars, status, content_version, ruleset_version, decided_by
                  FROM review WHERE review_id = :id FOR UPDATE
                """).param("id", d.reviewId()).query(ReviewRow.class).optional().orElse(null);
        if (r == null) return Outcome.UNKNOWN_REVIEW;

        // 2. Staleness and precedence (K7).
        if (d.contentVersion() != r.contentVersion())           return Outcome.STALE_CONTENT;   // user edited since
        if (r.decidedBy().equals("HUMAN") && d.source() == Source.MODEL)
                                                                return Outcome.OVERRIDDEN;      // human sticks
        if (d.source() == Source.MODEL && d.rulesetVersion() < r.rulesetVersion())
                                                                return Outcome.STALE_RULESET;
        if (d.status().equals(r.status()) && d.rulesetVersion() == r.rulesetVersion())
                                                                return Outcome.NO_CHANGE;       // redelivery

        // 3. Contribution before and after, derived from state, never from the event type.
        Integer before = r.status().equals("PUBLISHED") ? Integer.valueOf(r.stars()) : null;
        Integer after  = d.status().equals("PUBLISHED") ? Integer.valueOf(r.stars()) : null;

        jdbc.sql("""
                UPDATE review SET status = :s, ruleset_version = :rv, decided_by = :by, updated_at = now()
                 WHERE review_id = :id
                """).param("s", d.status()).param("rv", d.rulesetVersion())
                   .param("by", d.source().name()).param("id", d.reviewId()).update();

        // 4. Histogram delta. Lock order is always review row, then rating row.
        if (!Objects.equals(before, after)) {
            RatingRow rating = applyDelta(r.businessId(), before, after);
            outbox.save(OutboxRecord.ratingChanged(r.businessId(), rating));     // absolute values + version
        }
        outbox.save(OutboxRecord.reviewStatusChanged(r, d));
        return Outcome.APPLIED;
    }

    private RatingRow applyDelta(long businessId, Integer before, Integer after) {
        int[] d = new int[6];
        if (before != null) d[before]--;
        if (after  != null) d[after]++;
        return jdbc.sql("""
                INSERT INTO business_rating AS b (business_id, c1, c2, c3, c4, c5, version)
                VALUES (:b, :d1, :d2, :d3, :d4, :d5, 1)
                ON CONFLICT (business_id) DO UPDATE
                   SET c1 = b.c1 + EXCLUDED.c1, c2 = b.c2 + EXCLUDED.c2, c3 = b.c3 + EXCLUDED.c3,
                       c4 = b.c4 + EXCLUDED.c4, c5 = b.c5 + EXCLUDED.c5,
                       version = b.version + 1, updated_at = now()
                RETURNING business_id, c1, c2, c3, c4, c5, version
                """).param("b", businessId)
                    .param("d1", d[1]).param("d2", d[2]).param("d3", d[3]).param("d4", d[4]).param("d5", d[5])
                    .query(RatingRow.class).single();
    }
}
```

The user edit and delete paths use the same shape: lock the row, compute `before` from the current state and `after` from the new state, update the review (bumping `content_version` on an edit), call `applyDelta`. There is exactly one function in the codebase that changes a histogram.

### 4.2 Asynchronous chain: parallel handlers that are really abandoned on timeout

```java
@Component
public class AsyncModerationChain {
    private final RulesetProvider rulesets;
    private final Map<String, Semaphore> bulkheads;       // per downstream dependency, sized to its capacity
    private final ExecutorService vthreads = Executors.newVirtualThreadPerTaskExecutor();

    public ModerationDecision run(ReviewContext ctx) throws InterruptedException {
        Ruleset rs = rulesets.current();
        record Running(ModerationHandler handler, Future<Verdict> future) {}

        List<Running> running = rs.async().stream()
                .map(h -> new Running(h, vthreads.submit(() -> guarded(h, ctx))))
                .toList();

        List<Verdict> verdicts = new ArrayList<>();
        long start = System.nanoTime();
        for (Running r : running) {
            long remaining = r.handler().budget().toNanos() - (System.nanoTime() - start);
            try {
                verdicts.add(r.future().get(Math.max(remaining, 0), TimeUnit.NANOSECONDS));
            } catch (TimeoutException | ExecutionException e) {
                r.future().cancel(true);                           // interrupts the virtual thread
                verdicts.add(r.handler().onFailure().verdict(r.handler().name()));
            }
        }
        return rs.policy().decide(ctx, rs.version(), verdicts);
    }

    private Verdict guarded(ModerationHandler h, ReviewContext ctx) throws InterruptedException {
        Semaphore s = bulkheads.get(h.name());
        if (!s.tryAcquire(h.budget().toMillis(), TimeUnit.MILLISECONDS))
            return h.onFailure().verdict(h.name());                // dependency saturated: shed, do not queue
        try { return h.evaluate(ctx); }
        finally { s.release(); }
    }
}
```

Cancellation only works if the handler's HTTP client stops on interrupt **and** has its own connect and response timeouts set no higher than the handler budget. Both are required: the interrupt frees the thread, the client timeout frees the connection.

### 4.3 Bulk lane: batch listener, batched model calls, explicit rate limit

```java
@Component
class BulkRescoreListener {
    private final BatchScorer scorer;                 // one call scores up to 256 reviews
    private final RateLimiter limiter;                // e.g. Resilience4j, permits = reviews per second
    private final KafkaTemplate<String, ModerationDecision> decisions;

    @KafkaListener(topics = "review.rescore", groupId = "moderation-bulk", batch = "true", concurrency = "8")
    public void onBatch(List<RescoreRequested> batch) {
        for (List<RescoreRequested> chunk : Lists.partition(batch, 256)) {     // Guava
            RateLimiter.waitForPermission(limiter, chunk.size());
            for (ModerationDecision d : scorer.score(chunk)) {
                decisions.send("moderation.decisions", String.valueOf(d.businessId()), d);
            }
        }
    }
}
```

### 4.4 Configuration

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 256            # bulk lane: one model batch per poll chunk
    listener:
      ack-mode: batch

# Application-specific keys (not framework keys)
moderation:
  sync-budget-ms: 50
  handlers:
    spam-model:     { budget-ms: 300, on-failure: FAIL_HOLD, max-concurrent: 200 }
    reputation:     { budget-ms: 200, on-failure: FAIL_OPEN, max-concurrent: 100 }
    image-classify: { budget-ms: 500, on-failure: FAIL_HOLD, max-concurrent: 50  }
  bulk:
    reviews-per-second: 4000           # leaves 2,000/s of model capacity for the live lane
```

### 4.5 Search query

```json
{
  "size": 20,
  "query": {
    "function_score": {
      "query": {
        "bool": {
          "must":   [ { "multi_match": { "query": "ramen", "fields": ["name^2", "categories"] } } ],
          "filter": [
            { "geo_distance": { "distance": "2km", "location": { "lat": 40.7306, "lon": -73.9866 } } },
            { "range": { "price": { "lte": 3 } } }
          ]
        }
      },
      "functions": [
        { "gauss": { "location": { "origin": "40.7306,-73.9866", "scale": "1km", "decay": 0.5 } } },
        { "field_value_factor": { "field": "bayes_rating", "missing": 3.5 } }
      ],
      "score_mode": "multiply",
      "boost_mode": "multiply"
    }
  }
}
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. CQRS boundaries

**Write model:** `review` and `business_rating` in PostgreSQL. Small, normalised, transactional. It answers "what is true".

**Read models, each fed by events from the outbox:**

| Read model | Serves | Fed by | Acceptable staleness | Why |
|---|---|---|---|---|
| Search index document (rating, count, location, attributes) | Search results | `rating.changed`, business attribute changes | Up to 60 s for rating; minutes during a bulk re-run | A rating of 4.3 versus 4.4 in a result list for a minute changes no decision |
| Redis business page | Business page | `rating.changed`, `review.status` | Seconds | Readers cannot tell; the author's own review is patched in from the primary |
| Published-review feed | Review list | The partial index on the write store via replicas | Replica lag | No separate store needed at this size |
| "My reviews" | Profile | Primary or replica by `user_id` index | None for the author's own writes | Read-your-writes matters only to the author |

What makes CQRS worthwhile here is that reads and writes fail independently: search and pages stay up when PostgreSQL's primary or the moderation fleet is down, which a single service reading and writing one database cannot offer. What it costs is a consistency window that you must be able to state per read model, as above.

#### A2. To shard or not

**Do not shard.** The numbers: 1 TB after five years, 10 writes/s at peak, and reads are absorbed by replicas and caches. A single primary on modern hardware handles thousands of simple write transactions per second; this workload uses a fraction of a percent. Sharding would cost cross-shard uniqueness (one review per user per business), cross-shard access patterns, a routing layer and multi-cluster operations, to solve a problem the system does not have.

What the size does require is maintenance hygiene: keep the table's indexes few and partial; watch autovacuum on a 480M-row table; consider **hash partitioning by `business_id`** inside the one cluster so that vacuum, index rebuilds and reconciliation scans work on 1/64 of the data at a time. Partitioning changes the primary key to include `business_id` and requires unique indexes to include the partition key; check how your PostgreSQL version treats partial unique indexes on partitioned tables before committing to it.

**If growth forced sharding:** key by `business_id`. The correctness-critical transaction (review status plus that business's histogram) stays on one shard, and the dominant read (a business's reviews) is single-shard. "A user's reviews" becomes a secondary read model keyed by `user_id`, built from events. The one-review-per-user-per-business rule also stays single-shard because `business_id` is part of the unique key. Sharding by `user_id` would split a business's histogram updates across shards and reintroduce distributed transactions for the core invariant.

#### A3. Geo index choice

| Structure | How it works | Strengths | Weaknesses |
|---|---|---|---|
| Geohash on a B-tree | Interleave latitude/longitude bits into a string; nearby points often share a prefix | Works in any database or key-value store; easy sharding and cache keys | Cell-boundary discontinuities (K5); fixed cell size ignores density; cells are not square and shrink east-west with latitude |
| Quadtree | Recursively split a cell into four when it holds more than N points | Adapts to density: small cells downtown, huge cells in the desert | Usually an in-memory structure you build and replicate yourself; rebalancing on updates |
| S2 / H3 | Hierarchical cells on the sphere (S2: quadrilaterals along a space-filling curve; H3: hexagons) | Near-uniform cell area; good coverings of circles and polygons; H3 neighbours are equidistant | Another library and concept; still needs an exact filter afterwards |
| R-tree (PostGIS GiST) | Bounding rectangles in a balanced tree | True spatial predicates, polygons, nearest-neighbour ordering with the `<->` operator | Lives in the transactional database; combining with text relevance at high QPS is awkward |
| Search-engine geo-point (BKD tree in Lucene) | Block k-d tree over the encoded points | Geo filter, text, filters and scoring in one query; scales by replicas | A second system to keep in sync (topic 28) |

**Main search path: the search engine's native geo-point index.** The query is never "just geo"; it is text plus geo plus filters plus ranking, and that combination is what the engine is built for.

**Where the others still earn a place:**
- **Geohash:** cache keys and analytics buckets (density per cell, K6), and clustering map results.
- **PostGIS:** back-office and data-quality work (duplicate-listing detection, service-area polygons), at low QPS on a replica.
- **S2/H3:** if you later need region coverings (delivery zones, neighbourhood polygons) or uniform-area aggregation.
- **Quadtree:** worth knowing and explaining; rarely worth building when the engine already adapts via its tree.

#### A4. Search topology

**Reject geo-routing.** The index is 24 GB. That fits in the page cache of one node. Routing by region would create a shard holding New York that is far hotter and larger than the one holding Montana, turn boundary queries (New Jersey to Manhattan) into multi-shard queries anyway, and complicate every reindex. Geo-routing pays off when the index is too large to fan out across; this one is not.

**Shard count:** each query pays a fixed per-shard cost, so fewer shards means less fan-out. Use about **3 primaries of 8 GB**. Scale reads with **replicas**, not shards.

**Sizing (planning assumptions, to be measured):** if a query costs about 8 ms of CPU per shard, that is 24 ms per query; 8,000 QPS x 0.024 s = 192 cores at peak. At a 50% utilisation target that is about 400 cores, for example 12 data nodes of 32 cores, with 3 primaries and 3 replicas each (12 shard copies, one per node). Any node can die and every shard still has three copies.

**Single points of failure:**

| Component | Failure | Mitigation |
|---|---|---|
| Search API pods | None individually | Stateless, multi-zone |
| A search data node | Capacity drops by 1/12; shard copies elsewhere serve | Zone-aware allocation; N+2 capacity |
| Cluster managers | No index changes or shard reallocation; searches continue | Three dedicated manager-eligible nodes across zones |
| The whole search cluster (bad mapping change, bad reindex) | Search down | A second cluster in another region or a blue/green alias swap (topic 28); degraded fallback: cached popular queries |
| The indexing pipeline | Search is up but stale | Alert on indexing lag; ratings are also on the page cache path |
| Redis page cache | Hydration and pages fall to replicas | Cluster with replicas; request coalescing (topic 06) |

#### A5. Consistency versus availability

**Strongly consistent (one database transaction):**
- A review's status and its contribution to the histogram.
- One live review per user per business.
- The author's view of their own review.

**Eventually consistent:**
- Rating and count in search results and the cached page.
- The published-review feed on replicas.
- Moderation itself: a review is `PENDING` until scored.

**"1,204 reviews" but 1,203 in the list.** The header comes from the cached page document or `business_rating`; the list comes from a replica query over the partial index. Any of these produces the gap: replica lag after a publish; a cache entry older than the list; the viewer's own `PENDING` review merged into the list but not counted; or a not-recommended review that was counted by a drifted aggregate. The first three are transient and acceptable; the last is a bug (K1).

Fix what is cheap: serve the header count and the first page from the **same** read (same cached document or same replica snapshot), and label the author's own pending review clearly as not yet counted. Do not chase perfect agreement across pages of a list that can change while someone scrolls. What must hold is convergence: once writes stop, header and list agree, and reconciliation (K4) proves it.

#### A6. Latency budget

| Stage | Budget (p99) | Notes |
|---|---|---|
| Gateway, auth, request parsing | 10 ms | |
| Query building (geocode already resolved client-side or cached) | 5 ms | |
| Search cluster: query phase across 3 shards | 80 ms | Dominant. Cost grows with matching documents that must be scored |
| Search cluster: fetch phase for the top 20 | 20 ms | Grows with page size and stored-field size |
| Hydration from the page cache (one multi-get) | 15 ms | |
| Personalisation, serialisation, network | 30 ms | |
| Headroom | 40 ms | GC, retries on a slow shard copy |

**Knobs and what each costs:**
- **Shard count:** fewer shards cut fan-out and tail latency (the slowest shard sets the response time) but cap single-query parallelism.
- **Candidate set:** the geo filter runs in filter context (cacheable, no scoring); only text matches inside the radius are scored. A broad query ("food") in Manhattan scores tens of thousands of documents. Cap with a tighter default radius in dense cells (K6) or a two-phase rank: cheap score for all, expensive rescoring for the top few hundred.
- **Page size and deep pagination:** `from + size` makes every shard produce `from + size` hits. Limit depth and use a cursor (`search_after`) beyond the first pages.
- **Fetch only identifiers** and hydrate from the cache: smaller fetch phase, and ratings on the result come from the fresher store.
- **Caching:** cache candidate sets per quantised cell and popular query (J6), not final responses.
- **Replicas:** add throughput and tail-latency tolerance; they do not make a single query faster.
- **Throughput versus latency on indexing:** a longer refresh interval and larger bulk batches raise indexing throughput and lower search-side churn at the cost of freshness. Ratings can tolerate 30–60 s.

#### A7. [Staff] Review bombing

**What each layer does unaided:**
- **Synchronous tier:** per-user limits do nothing (each account posts once). Per-business velocity counters fire within seconds: normal is a few reviews a day; this is 100/s.
- **Asynchronous tier:** 100/s is well inside model capacity, but the model was trained on spam, not on angry genuine people, and many of these reviews will score as legitimate text. Reputation signals (new account, no other activity, far from the business, arrived via an external link) are more telling than content.
- **Aggregate:** every `PUBLISHED` one-star review moves the histogram correctly. Correct arithmetic, wrong outcome: a 4.5-star business shows 1.8 by evening.
- **Search ranking:** the rating feeds ranking, so the business drops out of results it has earned over years.

**Controls:**
1. **Velocity-triggered hold.** A synchronous handler returns `Hold` when a business's review velocity exceeds a multiple of its baseline and the author lacks history. The review is accepted and stored as `PENDING`; it contributes nothing. No content is lost, and nothing is published unscored.
2. **Business-level circuit: posting paused.** Above a higher threshold, flag the business and return 429 `POSTING_PAUSED` with an explanatory message, and show a public notice on the page. Yelp has publicly described alerts of this kind that temporarily disable posting during unusual activity. This is a product decision implemented as a feature flag per business, set automatically and reviewed by a human.
3. **Human review queue with sampling.** Moderators decide the cohort, not 50,000 individual reviews: a cohort decision (`source = HUMAN`, applied as a batch on the bulk lane) removes or not-recommends reviews matching the event window and reputation profile.
4. **First-hand-experience signals** raise genuine customers above the hold threshold: account age, prior reviews, check-ins or transactions at the business, device history.
5. **Ranking damping.** Search ranks on a Bayesian rating over a longer window (K6), so even published bursts move ranking slowly.
6. **Reversibility.** Because contributions are derived from status, lifting the hold or reversing a cohort decision re-counts exactly; nothing needs manual correction.

**Engineering consequences:** all 50,000 reviews hash to one `business_id` partition key. Throughput per key is serial by design, which at roughly 200–300 decisions per second per partition is enough for 100/s; say you checked. The hot partition delays other businesses on it by a little; that is acceptable, and the alternative (keying by review) reintroduces row contention on the histogram (K3).

**The Staff point:** the system must distinguish "the arithmetic is correct" from "the rating is meaningful". The first is an engineering invariant; the second is a policy, and the architecture's job is to make policy cheap to apply and to reverse.

### Java, Spring Boot, and concurrency

#### J1. Synchronous moderation

**Arithmetic.** Each submission holds a Tomcat thread until something gives up. With no client timeout, that is the load balancer's 60 s. At 10 submissions/s, threads in use climb by 10 per second; all 200 are occupied after **20 seconds**. From then on business pages, served by the same pool, queue and fail, although they never call the model. Ten requests per second took down a service doing fifteen thousand, because the limit is concurrent threads, and concurrency is rate multiplied by duration: 10/s x 60 s = 600 wanted against 200 available.

**Retries.** Each client retries three times, so the effective arrival rate becomes up to 40/s and saturation takes 5 seconds. Worse, some of the original requests did not fail; they are still in flight and may complete. Without protection, a user ends up with duplicate reviews. Two protections, both needed:
- An `Idempotency-Key` on the request (mechanics in topic 02), so a retry returns the first result.
- The partial unique index on `(user_id, business_id)`, which makes a duplicate impossible regardless of client behaviour. On violation return 409 with the existing review id.

**The third option.** Rejecting loses content; publishing unscored lets spam through at exactly the moment an attacker would choose. The third option is **accept and hold**: store the review as `PENDING`, tell the user it is being processed, and publish when scoring succeeds. That requires:
- a status that is neither published nor rejected, excluded from the rating and public lists;
- a durable hand-off (outbox to Kafka) so the scoring request survives restarts;
- the author's own view reading from the primary so they see their review;
- a sweeper for reviews pending too long, and an alert on the age of the oldest pending review.

**Other fixes that follow:** connect and response timeouts on every client; separate deployables (or at least separate thread pools and ports) for the read and write paths so they cannot starve each other, which is the bulkhead idea from topic 06 applied to CQRS.

#### J2. Chain of Responsibility, two tiers

**Interface and verdicts:** section 2. Four verdicts rather than a boolean, because moderation has four distinct outcomes: fine, definitely not, cannot tell yet, and "here is evidence, let the policy decide".

**Admission rule for the synchronous tier.** A handler may run in the request thread only if it is (a) local computation or a single sub-millisecond lookup (Redis counter, in-memory rule set), (b) bounded in time without relying on a remote service's good behaviour, and (c) high-precision: a synchronous `Reject` is shown to the user, so it must be explainable (too short, contains a link, posting too fast). Typical members: schema and length, banned patterns, duplicate-text hash against the author's recent reviews, per-user and per-business velocity. Everything probabilistic or remote goes to the asynchronous tier.

**Failure mode per handler.** A global policy is wrong in both directions. If the reputation graph is down, passing is reasonable: it is a secondary signal. If the spam model is down, passing publishes unscored content, so that handler must fail to `Hold`. If the image classifier is down and the review has no images, it should not matter at all. Only the handler's author knows what its absence means, so the handler declares it and the chain enforces it.

**What re-runnability changes.** In topics 04, 07 and 08 a chain decides once, in the request, and its decision is final. Here:
- **Decisions are versioned.** The set of handlers, their order and thresholds form an immutable `Ruleset` with a version number, stamped on every decision. "Why is this review not recommended?" must be answerable months later: ruleset 42, spam signal 0.91, threshold 0.8.
- **Handlers must be pure with respect to their inputs**, or record the inputs they used. A handler that reads "the author's review count right now" gives a different answer on replay; store the signals with the decision.
- **Decisions name what they judged** (`contentVersion`), so a decision on text the user has since edited is discarded.
- **New handlers ship in shadow mode:** they run and log their verdict but the policy ignores them, so you can compare against the current ruleset on live traffic before they count.
- **The chain's output is an event**, not a side effect: the worker emits a decision; a different component applies it. That is what makes a re-run a replay rather than a migration.

#### J3. The in-memory moderation queue

**Why the pool stays at 8.** `ThreadPoolExecutor` adds threads beyond the core size only when the queue **rejects** an offer. Spring's `ThreadPoolTaskExecutor` defaults the queue capacity to effectively unbounded, so the queue never fills, and `maxPoolSize=64` is never used. Capacity is 8 threads / 0.15 s = about 53 reviews/s; at 100/s the queue grows by 47 a second.

**Why reviews are stuck after a deploy.** The queue is objects on the heap. On shutdown the executor either drops queued tasks or waits a bounded time; either way a pod replaced during the burst loses whatever was queued. Those reviews are `PENDING` in the database and nothing will ever score them. Two fixes, both needed:
1. **Make the queue durable:** the transaction that inserts the review writes an outbox row; scoring is driven by Kafka, whose offsets survive restarts.
2. **A sweeper as a safety net:** using `ix_review_pending`, find reviews pending longer than a few minutes and re-publish a scoring request. Decisions are idempotent (K2), so over-triggering is harmless.

**The 20-million-task admin job.** Each queued task holds its lambda and captured arguments, perhaps 200 bytes, plus the review if it was loaded eagerly. 20M x 200 B = 4 GB before any review bodies. The pod dies with `OutOfMemoryError`, taking the live queue with it. Even if it survived, live reviews would sit behind 20 million bulk tasks: at 53/s that is more than four days. Bulk work needs its own durable, throttled lane (K7).

**Sizing an I/O-bound stage.** The textbook estimate is threads = cores x target utilisation x (1 + wait time / compute time); with 150 ms waiting and 5 ms computing that permits about 30 threads per core. That formula only tells you what the worker can sustain. The real limit is **the downstream's capacity**: the model fleet handles 6,000 scores/s, and it does not matter how many threads you could run. So:
- size concurrency per dependency from that dependency's capacity, and enforce it with a semaphore or rate limiter;
- use a bounded queue with a rejection policy that pushes back (stop polling, or `CallerRunsPolicy` on a consumer thread) rather than buffering;
- keep CPU-bound stages (text feature extraction) on a small fixed pool of about the core count, separate from I/O stages.

Topic 04 covers `@Async` defaults and pool starvation in general; the additions here are that an in-memory queue is data loss waiting for a deploy, and that concurrency is a property of the dependency.

#### J4. Parallel handlers with timeouts

**Why resources climb.** `orTimeout` completes the **future** exceptionally after 300 ms. It does not stop the task that was going to complete it. The thread calling the image classifier is still blocked in a socket read, holding a connection, a thread (or a pool slot), and the request and partial response buffers. Each review leaves one more hung call behind. With a platform thread pool the pool eventually fills and every handler stalls; with an async HTTP client the connection pool fills; either way memory grows with the number of abandoned calls. `allOf` adds a second trap: it waits for all futures, so without the timeout one hung call blocks the whole decision.

**Rewrite:** section 4.2. The essentials:
- Run each handler on a virtual thread and keep the `Future`.
- Wait with a deadline per handler; on timeout call `cancel(true)`, which interrupts the virtual thread, and substitute the handler's declared failure verdict.
- The HTTP client must respond to interruption and must have its own connect and response timeouts no longer than the handler's budget. The interrupt releases the thread; the client's timeout is what guarantees the socket is released even if interruption is not honoured.
- Java 21's structured concurrency API (`StructuredTaskScope`) expresses this directly, with automatic cancellation of siblings and a deadline on `join`, but it is a preview API in 21 and its shape has changed across releases. Use it if your organisation accepts preview features; otherwise the explicit version above does the same job.

**Concurrency limits with virtual threads.** A platform pool of 50 threads was, accidentally, a limit of 50 concurrent calls. Virtual threads remove it: a backlog of 100,000 messages becomes 100,000 concurrent requests to the model fleet. Put the limit back deliberately: a semaphore per dependency sized to its capacity (`max-concurrent` in 4.4), acquired with a timeout so that saturation becomes a `Hold` verdict instead of a queue. Topic 06 covers bulkheads in general; the specific point here is that the limit belongs to the dependency, not to the worker.

#### J5. Lost update on the aggregate

**Interleaving at `READ COMMITTED`:**

| Step | Thread A (review X, 5 stars) | Thread B (review Y, 4 stars) |
|---|---|---|
| 1 | `SELECT` rating: count 100, sum 430 | |
| 2 | | `SELECT` rating: count 100, sum 430 |
| 3 | `UPDATE ... SET count = 101, sum = 435`; commit | |
| 4 | | `UPDATE ... SET count = 101, sum = 434` (waits for A's row lock, then proceeds); commit |

B's statement sets absolute values computed from a stale read. PostgreSQL re-checks B's `WHERE business_id = ?` after A commits; it still matches, so B's write goes through and A's increment is gone. Final count 101, truth 102. Read-modify-write through an entity without a version is a lost update at any isolation level below repeatable read. It was invisible in normal operation because two decisions for one business within the same few milliseconds were rare; the re-run made them common.

**Fixes:**
1. **Atomic SQL delta:** `SET c5 = c5 + 1` in a single statement. The database reads the latest committed value under the row lock. No retry, no stale read. This is `applyDelta` in 4.1.
2. **Optimistic version (`@Version`):** B's update matches zero rows and throws; retry in a new transaction. Correct, but during a re-run on a popular business the retry rate is high and wasted work grows with concurrency.
3. **Serialise by key:** partition `moderation.decisions` by `business_id` so a single consumer thread handles a business. No contention on the row at all.

**Choice: 1 and 3 together.** The atomic delta is correct under any concurrency, and keying by business removes the lock waits and the deadlock risk in K3. Optimistic locking is the right tool when the new value depends on application logic that must see the current state (topic 01's state machine), not for commutative increments.

#### J6. Search result cache

**As built:** six decimal places is about 0.1 metre. Two requests never share a key; even one user standing still produces different keys from GPS jitter. The hit rate is effectively zero, and every search adds an entry. If the cache is bounded by entry count the result is constant eviction churn and allocation pressure; if it is unbounded it is a memory leak (topic 06 covers the general case).

**Quantising the origin** to a geohash-6 cell (about 1.2 km x 0.6 km) or geohash-7 (about 150 m) raises the hit rate sharply, since many users share a cell and popular queries repeat. But a cached **response** now contains distances and a distance-based ordering computed from the cell centre, not from the user. The café shown as "50 m" is 400 m away; "sort by distance" is wrong near the top; businesses just inside the radius from the centre but outside it from the user appear.

**Keep the cache, drop the error:** cache the **candidate set**, not the response.
- Key: (geohash cell, normalised query, filters). Value: business ids with coordinates and the engine's relevance score, fetched for a radius slightly larger than requested (radius plus the cell's half-diagonal) so every user in the cell is covered.
- Per request: compute the exact distance from the true origin, drop candidates outside the true radius, combine distance with the cached relevance, sort, take the top 20, hydrate.
- TTL of about 60 s; rating and open-now come from hydration, so the cache holds nothing that goes stale quickly.
- Bound by weight (bytes), not entry count; candidate lists vary greatly in size.
- A shared cache (Redis) gives a much better hit rate than per-pod caches when there are many pods; a small local cache in front handles the hottest keys.
- Hot cells will stampede on expiry; coalesce loads per key (topic 06).

### Database, transactions, and Kafka

#### K1. Aggregate drift

Every item below makes `count + 1` wrong:

1. **Redelivery.** After a rebalance or a consumer crash before the offset commit, `ReviewPublished` is delivered again and counted twice.
2. **Producer or CDC duplicates.** A connector restart re-emits recent events with the same effect.
3. **Edits.** The user changes 5 stars to 2. If the event is `ReviewEdited` with only the new value, the consumer cannot subtract the old one; if it carries both, a replay subtracts and adds twice.
4. **Deletes.** `ReviewDeleted` for a review that was never counted (still `PENDING` or not recommended) decrements a count it never incremented.
5. **Moderation flips.** `PUBLISHED` to `NOT_RECOMMENDED` and back: each direction needs the opposite delta, and any missed or duplicated flip is permanent.
6. **Out-of-order delivery.** `Unpublished` processed before `Published` (retry topics, repartitioning; see topic 01 K3) decrements first, possibly below zero, then increments: the net is right only if nothing was clamped or rejected in between.
7. **Re-runs.** Replaying history through a new model emits `Published` for reviews that were already published under the old one. An event-typed consumer counts them again.
8. **Business merges.** Two listings for one business are merged; reviews move from B to A. If the merge updates reviews without emitting per-review events, A's aggregate misses them and B's keeps them.
9. **Lost events.** A non-transactional publish (dual write, topic 01) drops an event; the count is short forever.
10. **Consumer-side lost update.** Read-modify-write in the consumer (J5).
11. **Repair jobs.** An ad-hoc recount that overwrites the row while events are in flight double-applies or loses the ones around it (K4).
12. **Skipped poison messages.** An event sent to a dead-letter topic and never redriven is a silent missing delta.

The common root: the consumer applies a delta **implied by an event type** to a counter that has no memory of what it has already counted. Any imperfection in delivery becomes a permanent error, and nothing in the data can reveal it.

#### K2. A drift-proof aggregate

**Store a histogram** (`c1` to `c5`). The average and count derive from it; the star-distribution chart on the page needs it anyway; and integer bucket counts have no rounding. A stored average cannot be updated without the count and accumulates floating-point error. Sum and count work, but cannot produce the distribution and make edits (2 stars to 4) less obvious than "decrement c2, increment c4".

**Derive the delta from state, under a lock.** The contribution of a review is a pure function of its row: `PUBLISHED` contributes its stars, anything else contributes nothing. To change a review:
1. `SELECT ... FOR UPDATE` the review row. Compute `before` from the current row.
2. Compute `after` from the intended new state.
3. Update the review; apply `(-before, +after)` to the histogram in the same transaction.

**Why re-application is harmless.** Apply the same decision twice: the second time the row already has the target status, so `before == after` and the delta is zero. Apply a `Published` then an `Unpublished` in either order with the right staleness rule and the final contribution matches the final status. The event no longer says "add one"; it says "the status should be X", and the database works out what that means given what is already counted.

**Rejecting stale decisions.**
- **Content:** each decision carries the `contentVersion` it scored. If the user has edited since, the versions differ and the decision is discarded; the edit already triggered a new scoring request.
- **Ruleset:** a model decision with a lower `rulesetVersion` than the row's is discarded. Equal version and equal status is a redelivery: no-op.
- **Source precedence:** a human decision is not overridden by a model decision (K7).

**Is a dedup table needed?** No. Topic 01's consumer needed `processed_event` because its side effect (creating a settlement job) was not naturally idempotent. Here the operation is a state assignment guarded by versions, and the delta is recomputed from the row. That is cheaper (no extra insert per event, no table to purge) and stronger (it also handles reordering and replays under new event ids). Prefer idempotence by construction where the domain allows it; keep dedup tables for effects that cannot be expressed as "set to this state".

**Same transaction or separate consumer?** Same transaction. The review and the histogram live in the same database, the write rate is tiny, and one transaction gives exactness with no window. A separate aggregator service consuming events would add a consistency window and the delivery problems of K1, to scale a workload of at most a few thousand updates per second during re-runs. The event-driven part is the **propagation** of the already-correct aggregate to read models, where absolute values plus a version make ordering irrelevant. If reviews and ratings were ever in different stores, the same design carries over: the aggregator keeps a per-review "currently counted as" record and derives deltas from it.

#### K3. Deadlocks in the re-run

**Cause.** Each batch transaction updates up to 500 review rows and the histogram rows of up to 500 businesses, in the order the messages arrived. Worker 1's batch touches business 7 then business 9; worker 2's touches 9 then 7. Each holds one histogram row lock and waits for the other. PostgreSQL detects the cycle after `deadlock_timeout` (1 s by default) and aborts one transaction, which rolls back all 500 decisions and retries, colliding again. Popular businesses appear in many batches, so the probability rises with batch size and worker count. (General lock-ordering theory is in topics 02 and 03.)

**Ways out:**

| Option | How | Trade-off |
|---|---|---|
| **Serialise by key** | Partition `moderation.decisions` by `business_id`; one consumer thread per partition. Two transactions never touch the same business | Chosen. Removes the conflict rather than managing it. A very hot business limits its partition's throughput (A7), which is acceptable |
| **Consistent lock order within the batch** | Sort the batch by `business_id` (and review id), aggregate the deltas per business, and apply them in that order | Keeps large batches and cross-partition parallelism. Requires every writer to follow the rule: the user-edit path locks one review and one business, which is compatible |
| **Small transactions** | One decision (or one business) per transaction | Simplest; no cycles possible with a single histogram row per transaction. Costs a commit per decision: at a few thousand per second that is fine with group commit, and it is what 4.1 does |

Also coalesce: 500 decisions for 40 businesses should produce 40 histogram updates, not 500. Retrying on deadlock (SQLSTATE `40P01`) is a safety net, not a design.

#### K4. Reconciliation

**Detector.**
- **Incremental, hourly:** for every business whose `business_rating.updated_at` falls in the last two hours (or every business seen on `rating.changed`), recompute the histogram from published reviews and compare. With about 100,000 reviews a day this touches at most a few thousand businesses per hour; each recount is an index-only scan of `ix_review_business_feed` (which includes `stars`), averaging tens of rows. Negligible.
- **Full, weekly, on a replica:** `SELECT business_id, stars, count(*) FROM review WHERE status = 'PUBLISHED' GROUP BY 1, 2`, compared against a snapshot of `business_rating`. About 1 TB at a few hundred MB/s of sequential read is around an hour or two. Because the replica and the snapshot are taken at slightly different moments, treat differences as **candidates** and confirm each on the primary with the locked recount below before repairing.
- **Metric:** number of businesses repaired per run. The target is zero; any non-zero value is a bug to investigate, not noise to tolerate.

**Race-free repair, per business:**

```sql
BEGIN;
-- 1. Ensure the row exists, then lock it.
INSERT INTO business_rating (business_id) VALUES (:b) ON CONFLICT DO NOTHING;
SELECT 1 FROM business_rating WHERE business_id = :b FOR UPDATE;

-- 2. Recount from the source of truth.
SELECT stars, count(*) FROM review
 WHERE business_id = :b AND status = 'PUBLISHED' GROUP BY stars;

-- 3. Overwrite only if different; bump version; write a rating.changed outbox row.
UPDATE business_rating SET c1 = :n1, c2 = :n2, c3 = :n3, c4 = :n4, c5 = :n5,
       version = version + 1, updated_at = now()
 WHERE business_id = :b;
COMMIT;
```

Why a concurrent decision cannot be lost or double-counted (at `READ COMMITTED`, where each statement sees data committed before it started). The decision applier always updates the review row first and the histogram row second.

- **Applier has not yet reached the histogram row when the repair locks it.** The applier's review update is uncommitted, so the recount in step 2 does not see it. The repair writes counts that exclude it and commits. The applier, which was blocked on the histogram row lock, now proceeds and adds its delta to the repaired values. Correct.
- **Applier already holds the histogram row lock.** The repair's `FOR UPDATE` in step 1 blocks until the applier commits. The recount in step 2 starts after that commit and sees the new status. The repair writes counts that include it. Correct.

There is no third case, because the histogram row lock orders the two transactions, and the recount is a separate statement issued after the lock is held. Two details matter: the recount must be its own statement after the lock (not part of the same statement as the lock, whose snapshot would predate the wait), and this reasoning assumes `READ COMMITTED`; under `REPEATABLE READ` the snapshot is taken at the first statement, so the lock would have to be the first statement and a blocked repair would need a retry. No deadlock is possible: the repair takes only the histogram lock and reads reviews without locking.

**Cheap constraint.** `CHECK (c1 >= 0)` and the same for the other buckets. An extra decrement (the most common drift) now fails the transaction loudly at the moment it happens, with a stack trace, instead of appearing months later as a rating that looks slightly off. A negative count is always a bug; make the database say so.

#### K5. Geohash boundary

**Why the café is missing.** A geohash cell is a rectangle. Two points 30 m apart can fall on opposite sides of a cell edge and have different geohashes; at major boundaries (for example where the first bits flip) they share no prefix at all, so no amount of shortening the prefix helps reliably. Searching only the user's own cell is searching a rectangle the user is somewhere inside, not a circle around them. A user near an edge sees almost nothing on the far side.

**Standard fix.** Query the user's cell **and its eight neighbours**, then filter by exact distance. The 3 x 3 block contains every point within one cell-dimension of the user wherever they stand in the centre cell. That is sufficient only if the cell's smaller dimension is at least the search radius.

**Arithmetic for a 2 km radius.** The circle's area is pi x 2² = 12.6 km².

| Approach | Cells | Area fetched | Over-fetch |
|---|---|---|---|
| Precision 5 (about 4.9 km x 4.9 km), centre + 8 neighbours | 9 | 9 x 24 = 216 km² | 17x |
| Precision 6 (about 1.2 km x 0.61 km), cells intersecting the circle | The bounding box is 4 km x 4 km: 4 / 1.2 = 3.3, so 4–5 columns; 4 / 0.61 = 6.6, so 7–8 rows; about 30–40 cells, fewer after dropping corners outside the circle | about 30 x 0.73 = 22 km² | under 2x |
| Precision 7 (about 153 m x 153 m), covering set | 4,000 / 153 = 26 per side, roughly 540 cells inside the circle | about 12.7 km² | about 1x |

Precision 5 is correct but reads 17 times the rows. Precision 7 reads almost exactly the right rows but needs hundreds of index range lookups. Precision 6 with a computed covering set is the balance: a few dozen lookups, under 2x over-fetch. The rule: pick the precision whose cells are somewhat smaller than the radius, compute the covering set of the circle, and use `WHERE geohash6 = ANY(:cells)` on a B-tree index. In Manhattan at about 5,000 restaurants per km², the precision-5 approach reads a million index entries; the precision-6 one reads about a hundred thousand, which is why the dense case decides.

**High latitudes.** Cell sizes above are at the equator. A degree of longitude shrinks with the cosine of latitude, so east-west cell width halves at 60° N. The 3 x 3 rule can then fail to cover the radius east-west; compute the covering set from actual cell bounds rather than assuming dimensions. (The antimeridian needs the same care: neighbours wrap.)

**Always after the cell lookup:** an **exact distance filter** (haversine or the database's geography distance) on the candidates. Cells are a coarse index; the answer is defined by distance. The search engine's `geo_distance` filter does both steps internally, which is one more reason to use it (A3).

#### K6. Density skew

**Doubling the radius.** In a dense area the first query succeeds. In a sparse one the service issues queries at 1, 2, 4, 8, 16 km, sequentially: five round trips, so rural p99 is about five times urban p99, and the sparse-area users are also the ones on slow networks. Each failed attempt also redoes the work of the previous one, since the smaller circle is inside the larger.

**Single-query designs:**
1. **Nearest-first with a cap.** One query filtered to a generous maximum radius (say 40 km) and sorted or scored by distance, returning the top 20. The engine's tree finds near points first; in Manhattan the top 20 are within 200 m, in Wyoming within 30 km. For "best match" use the decay function in 4.5, which lets a much better place slightly farther away win. Guard the dense case: a 40 km filter around Manhattan matches hundreds of thousands of documents to score, so choose the cap from density.
2. **Density-aware radius.** Precompute business counts per geohash-5 cell and per category (a small table, refreshed daily, held in memory). Look up the user's cell, pick the radius expected to contain a few hundred candidates, issue one query with that radius. Dense cells get 500 m, sparse ones 30 km. Fall back to design 1 if the estimate under-delivers.

A quadtree gives the same adaptivity structurally: descend to the leaf containing the user, then widen to siblings until enough points are collected. The density table is a flattened version of that idea layered on the engine you already run.

**Ranking small samples.** Rank on a **Bayesian (shrunk) average**: `(C x m + sum of stars) / (C + n)`, where `m` is the global mean (about 3.7) and `C` is a prior weight (about 10 reviews).
- 5.0 from 1 review: (10 x 3.7 + 5) / 11 = 3.82.
- 4.6 from 800 reviews: (37 + 3,680) / 810 = 4.59.

The established place ranks higher, as it should, and a new place rises as evidence accumulates. Display the plain average; rank on `bayes_rating`. Both come from the histogram, so the projector computes them together.

**Zoomed-out viewport with 50,000 matches.** Do not return 50,000 pins. Return (a) the top 20–50 by rank within the bounding box as individual results, and (b) **clusters**: a grid aggregation over the viewport (geohash or map-tile grid at a precision chosen from the zoom level) giving a count and a representative point per cell. As the user zooms in, the precision increases until cells contain few enough points to show individually. Cap the aggregation's bucket count, and cache cluster responses per tile and query since many users view the same tiles.

#### K7. Model re-run

**Delay arithmetic.** 300 million messages ahead of every live review on the same partitions. At the model fleet's 6,000 scores/s, with everything devoted to the backlog: 300M / 6,000 = 50,000 s = about **14 hours**. At a more realistic 5,000/s it is about 17 hours. A review submitted during the re-run waits behind whatever backlog remains on its partition: hours. Requirement 5 is violated, the "oldest pending review" alert fires, and users conclude the product is broken.

**Redesign:**
- **Two lanes.** `review.submitted` for live traffic and `review.rescore` for bulk, with separate consumer groups and separate deployments. The live lane's lag is unaffected by the bulk backlog.
- **Shared-capacity budget.** The model fleet is shared, so the bulk lane is rate-limited (4,000/s in 4.4) to leave headroom for live traffic, and the live lane's semaphore has priority. 300M / 4,000 = about 21 hours; accept a longer re-run to protect live latency. Throttle further during peak hours.
- **Batching on the bulk lane** (4.3): a batch listener sends 256 reviews per model call, which is how the fleet reaches its capacity figure. The live lane scores individually for latency.
- **Partition key `business_id`** on both the request topics and `moderation.decisions`: decisions for a business are applied serially (K3, J5), and rating changes for a business arrive at projectors in order. Skew is mild: the largest business has tens of thousands of reviews out of 300 million.
- **Producing the backlog:** the job walks the review table by primary key range on a replica and publishes requests at the bulk rate, checkpointing the last id so it can resume. It does not load ids into memory (J3).
- **Only emit changes.** The bulk worker compares the new decision with the review's current status and ruleset and emits a decision only when the status changes, plus a lightweight "ruleset confirmed" update that can be batched. With 2% flips that is 6 million meaningful decisions instead of 300 million transactions.

**Precedence, enforced in the applier (4.1), under the row lock:**
1. A decision for an older `contentVersion` is discarded.
2. A **human** decision outranks any model decision and stays until the content changes (an edit resets `decided_by` and triggers rescoring) or another human decision replaces it.
3. Among model decisions, the higher `rulesetVersion` wins; a lower one is discarded as stale. This handles the retried old-model decision arriving late.
4. Equal ruleset and equal status is a redelivery: no-op.

It must be enforced where the state is, in the transaction that holds the row lock. Enforcing it in the workers or by trusting topic order fails for exactly the cases in the question: retries, two lanes with no mutual ordering, and a human acting concurrently.

#### K8. [Staff] Propagating rating changes

**Volume.** 2% of 300 million is **6 million** status flips, each changing one business's histogram. Applied naively that is 6 million `rating.changed` events and 6 million search-document updates in under a day, about 70–80 per second sustained, and far burstier in practice because popular businesses flip many reviews close together. A partial update in a Lucene-based engine is not in-place: the document is re-indexed and the old version marked deleted. Six million rewrites against 8 million documents means most of the index is rewritten, segments fill with deleted documents, merges compete with queries for I/O and CPU, caches are invalidated on every refresh, and search p99 suffers during the busiest hours.

**Coalescing.** The 6 million flips touch far fewer businesses than 6 million, and for each business only the final histogram matters.
- `rating.changed` carries **absolute values and a version**, keyed by `business_id`, on a compacted topic. The projector can drop any event for which a newer one for the same key exists.
- The search projector **debounces**: it keeps the latest pending rating per business in a small map and flushes on a timer (every 30–60 s during a re-run), sending one bulk request with one update per business. A business whose rating changed 400 times in that minute is written once.
- Skip no-ops: if the displayed (half-star rounded) rating, count bucket and `bayes_rating` to two decimals are unchanged, the search document does not need the write at all. Many flips on large businesses change nothing visible.
- During the re-run, lengthen the index refresh interval and cap the projector's bulk rate; ratings tolerate a minute or more.

**Order tolerance.** Each projection stores `rating_version` and applies an update only if the incoming version is greater. Two lanes, retries and debouncing can all reorder events; the version from `business_rating` makes "latest wins" well defined. The mechanics of conditional updates, bulk indexing and reindexing are topic 28. The page cache follows the same rule, as in topic 01's versioned cache writes.

**What you owe business owners, and the rollout.**
1. **Shadow first.** Run the new ruleset in shadow on live traffic and on a sample of history. Measure the flip rate and, more importantly, the distribution of rating changes per business: how many move by more than half a star, in which direction, in which categories.
2. **Review the outliers before they ship.** A business moving from 4.5 to 3.5 is either a correct catch of purchased reviews or a model error with real commercial harm. Sample and have people look.
3. **Stage it.** Roll out by region or by business-id range over days, with the bulk rate limiter as the dial, and watch complaint and appeal rates between stages.
4. **Keep it reversible.** Because every decision records its ruleset version and the previous status is in the event log, rolling back is another re-run with the old ruleset given a higher version number; contributions recompute themselves. Say explicitly that rollback takes as long as the roll-forward.
5. **Explainability.** Support must be able to answer "why did my rating change?": which reviews changed status, under which ruleset. That is a query on the decision log, which the design retains.
6. **Communication and smoothing.** Notify owners of material changes, and consider applying large aggregate moves once the business's re-score is complete rather than dribbling partial states, which coalescing by business already approximates.
7. **Success metrics agreed in advance:** precision on a labelled sample, appeal rate, and no regression in live-lane latency or search p99 during the re-run.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Rating does not match published reviews; error never heals | Event-typed `+1 / -1` counter fed by at-least-once delivery | Histogram delta derived from the row's before-image under a lock, in the review's own transaction |
| Counts too low after concurrent decisions | Read-modify-write of the aggregate entity | Atomic `SET c = c + :d`; key the topic by `business_id` |
| `deadlock detected` during a re-run | Batches touch histogram rows in different orders | One business per consumer thread; or sort and coalesce per business; small transactions |
| Negative bucket or silent drift | Extra decrement | `CHECK (c >= 0)`; hourly incremental and weekly full reconciliation; lock-then-recount repair |
| Business pages down when the model fleet hangs | Remote call in the request thread with no timeout; shared pool | Sync tier is local and budgeted; accept as `PENDING`; score asynchronously; separate read and write deployables |
| Reviews stuck `PENDING` after a deploy | In-memory executor queue lost | Outbox to Kafka; sweeper on a partial index |
| Pool stuck at core size under load | Unbounded queue means `maxPoolSize` is never used | Bounded queue; size concurrency from the dependency's capacity |
| Connections and memory climb though decisions are on time | `orTimeout` abandons the future, not the call | Cancel with interrupt plus client timeouts; semaphore per dependency |
| Nearby business missing | Single geohash cell; boundary discontinuity | Covering set or neighbours, then exact distance filter; or native geo-point index |
| Slow search in rural areas | Expanding-radius retry loop | One nearest-first query with a cap, or density-aware radius |
| One-review 5.0 outranks everything | Ranking on the raw average | Bayesian average for ranking; plain average for display |
| Search cache never hits, memory grows | Full-precision coordinates in the key | Cache candidate sets per quantised cell; compute distance per request |
| Live reviews delayed for hours | Bulk re-score on the live topic | Separate lanes, rate-limited batched bulk path, emit only changes |
| Old model's decision overwrites the new one | No precedence rule | Content version, human-over-model, highest ruleset wins; enforced under the row lock |
| Search cluster struggles during a re-run | Millions of per-flip document rewrites | Absolute versioned rating events, debounced and coalesced per business; skip no-op changes |
