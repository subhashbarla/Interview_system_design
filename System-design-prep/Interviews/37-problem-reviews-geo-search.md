# 37 — Problem: Reviews, Ratings and Geo Search (Yelp)

**Self-test sheet. No answers here.** Reference guide: `37-solution-reviews-geo-search.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** rating-aggregate drift, moderation pipeline latency and executor saturation, geo-index boundary and density bugs, moderation re-runs flooding and double-counting.
**Patterns under test:** Chain of Responsibility (two-tier moderation), CQRS.
**Owned elsewhere (cross-referenced only):** outbox and CDC (01), `@Async` defaults and pool starvation basics (04), cache stampede and bulkheads (06), lock ordering (02, 03), search-index sync and reindexing (28).

---

## 1. Business and scale context

### Problem statement

You own two things at a local-business review platform:

1. **Reviews and ratings.** Users submit a 1–5 star review with text. Every review passes moderation: cheap rule checks at submission, then slower machine-learning and reputation checks. A review ends up `PUBLISHED` (shown, counted in the rating), `NOT_RECOMMENDED` (kept, shown in a secondary list, **not counted**), or `REMOVED`. The business's star rating and review count are shown on every search result and business page.
2. **Geo search.** "Ramen near me, open now, within 2 km", plus map-viewport search, ranked by a mix of relevance, distance and rating.

### Scale

| Metric | Value |
|---|---|
| Businesses | 8 million |
| Existing reviews | 300 million |
| Daily active users | 30 million |
| New reviews | 100,000/day (average 1.2/s, peak 10/s; a viral business can add 100/s for an hour) |
| Searches | 30M users x 5 = 150 million/day (average 1,700/s, peak 8,000/s) |
| Business page views | 300 million/day (average 3,500/s, peak 15,000/s) |
| Read-to-write ratio | (150M + 300M) / 100K = 4,500 : 1 |
| Review row | about 2 KB (text about 1 KB plus metadata and index overhead) |
| Review storage, 5 years | (300M + 100K x 365 x 5 = 482M) x 2 KB = about 1 TB before replication |
| Business document in the search index | about 3 KB; 8M x 3 KB = 24 GB per copy |
| Moderation model call | p50 60 ms, p99 150 ms; model fleet capacity 6,000 scores/s with batching |

### Functional requirements

1. Submit, edit and delete a review; one live review per user per business.
2. Two-tier moderation; decisions can change later (new model version, human moderator, user edit).
3. Rating and count per business reflect exactly the `PUBLISHED` reviews.
4. Search by text, category, radius or viewport, open-now, price; sort by best match, distance or rating.
5. A reviewer always sees their own review immediately, with its true status.

### Non-functional requirements

1. Search p99 under 200 ms; business page p99 under 100 ms; review submission p99 under 300 ms.
2. Search and page reads stay up when the write path or moderation is down.
3. **The displayed rating must equal the rating computed from published reviews**, within 60 seconds, and must never drift permanently.
4. A moderation outage must not lose reviews and must not publish unscored spam.
5. Re-scoring all 300 million reviews with a new model must not delay live reviews.

---

## 2. Architecture and scale pressure tests

**A1. CQRS boundaries.** With a 4,500:1 read-to-write ratio, what is the write model, what are the read models, and what feeds each? For each read model state how stale it may be and why that is acceptable.

**A2. To shard or not.** Reviews total about 1 TB after five years at 10 writes/s peak. Do you shard the review store? Defend the answer. If growth forced it, which shard key (`business_id` or `user_id`) and how do you serve the other access pattern?

**A3. Geo index choice.** Compare geohash on a B-tree, a quadtree, a hierarchical cell library (S2 or H3), an R-tree (PostGIS GiST), and the search engine's native geo-point index. Which do you use for the main search path and where, if anywhere, do the others still earn a place?

**A4. Search topology.** The index is 24 GB. Someone proposes routing by region "so a New York query only touches the New York shard." Evaluate: shard count, fan-out, hot shards, replicas, and the single points of failure on the search path.

**A5. Consistency versus availability.** Which facts in this system need strong consistency, and which can be eventual? The page header says "1,204 reviews" but paging through the list yields 1,203. Explain how that happens and whether you fix it.

**A6. Latency budget.** Break the 200 ms search p99 into stages. What dominates, and which knobs trade latency against throughput or result quality (shard count, page size, candidate set size, caching)?

**A7. [Staff] Review bombing.** A business goes viral for non-food reasons. 50,000 reviews arrive in two hours, mostly one-star, mostly from new accounts, at up to 100/s. Walk through what your moderation tiers, rating aggregate and search ranking do. What product and engineering controls prevent the rating from being hijacked without silencing genuine customers?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Synchronous moderation.** The first version:

```java
@PostMapping("/v1/reviews")
public ReviewView submit(@RequestBody SubmitReview req) {
    SpamScore score = spamClient.score(req);          // HTTP to the model fleet, no timeout configured
    Review review = reviewService.save(req, score.isSpam() ? NOT_RECOMMENDED : PUBLISHED);
    return ReviewView.of(review);
}
```

The model fleet has a bad deploy: connections are accepted and never answered. The load balancer's idle timeout is 60 s. Tomcat has 200 threads and the same deployable also serves business pages.
- With arithmetic, how long until business pages fail, given only 10 review submissions per second?
- Mobile clients retry three times. What does that do, and what protects you from triple reviews?
- When the model is unavailable you must choose between rejecting reviews and publishing them unscored. What is the third option and what does it require architecturally?

**J2. Chain of Responsibility, two tiers.** Redesign moderation as a chain.
- Show the handler interface and the verdict type. A handler can pass, hard-reject, hold for later, or contribute a signal to a combined score.
- Which checks belong in the synchronous tier and what is the admission rule for a handler to be allowed there?
- Each handler must declare what happens when it fails or times out. Why per handler rather than one global policy?
- Earlier topics used Chain of Responsibility for validation (04), checkout (07) and authorization rules (08). What is different about a chain whose decisions must be **reproducible and re-runnable** months later?

**J3. The in-memory moderation queue.** Version two moved scoring to `@Async` with `corePoolSize=8`, `maxPoolSize=64`, and no queue capacity set.
- During a 100/s burst the pool never grows beyond 8 threads. Why?
- After a deploy during that burst, several thousand reviews are `PENDING` forever. Why, and what two things fix it?
- An admin endpoint "rescore everything for business chain X" submits 20 million tasks to the same executor. What happens?
- How do you size the worker concurrency for an I/O-bound stage, and what is the real limit?

**J4. Parallel handlers with timeouts.** The asynchronous tier calls three services in parallel (spam model, reviewer-reputation graph, image classifier) using `CompletableFuture.allOf(...)` with `orTimeout(300, MILLISECONDS)`.
- The image classifier hangs. The review is decided on time, but the worker fleet's outbound connections and memory climb steadily. Why?
- Rewrite the fan-out for Java 21 so that a timed-out call is actually abandoned, and say what else must be true of the HTTP client.
- With virtual threads the worker no longer has a natural concurrency limit. What protects the model fleet?

**J5. Lost update on the aggregate.** The decision applier:

```java
@Transactional
public void onPublished(long businessId, int stars) {
    BusinessRating r = ratingRepo.findById(businessId).orElseThrow();
    r.setReviewCount(r.getReviewCount() + 1);
    r.setStarSum(r.getStarSum() + stars);
    ratingRepo.save(r);
}
```

Normally correct. During a model re-run with 32 consumer threads, some businesses end up with counts lower than the number of published reviews.
- Explain the interleaving at `READ COMMITTED`.
- Give three fixes (atomic SQL, optimistic version, serialisation by key) and choose one for this workload.

**J6. Search result cache.** To cut search load, results are cached in a local Caffeine cache keyed by the full request, including the user's latitude and longitude to six decimal places.
- What are the hit rate and the memory behaviour?
- You quantise the origin to a geohash cell to raise the hit rate. What becomes wrong in the response, and how do you keep the cache without that error?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Aggregate drift.** Ratings are maintained by a consumer of `review.events`:

```sql
-- on ReviewPublished
UPDATE business_rating SET review_count = review_count + 1, star_sum = star_sum + :stars
 WHERE business_id = :b;
```

List every way this drifts from the truth. Aim for at least seven, covering redelivery, edits, deletes, moderation flips, ordering, re-runs and business merges.

**K2. A drift-proof aggregate.** Design the aggregate so that applying any decision any number of times, in any order, leaves the rating correct.
- What do you store (average, sum and count, or a histogram), and why?
- Where does the delta come from, and what makes re-application harmless?
- How do you reject a stale decision (older model version, or scored against text the user has since edited)?
- Is a dedup table (as in topic 01) needed here? Why or why not?
- Should the aggregate be updated in the review's own transaction or by a separate consumer?

**K3. Deadlocks in the re-run.** Bulk workers apply decisions in batches of 500 per transaction for throughput. With 16 workers the database log fills with `deadlock detected`. Explain, and give three ways out with their trade-offs.

**K4. Reconciliation.** Despite everything, you want proof that ratings are right.
- Design the drift detector and the repair. How often, against what, at what cost?
- The repair recomputes a business's histogram from its reviews while moderation decisions for that business keep arriving. Show that your repair cannot overwrite a concurrent change, statement by statement.
- What cheap database constraint turns a class of drift into an immediate error?

**K5. Geohash boundary.** Nearby search is implemented as: compute the user's geohash at precision 6, then `SELECT ... WHERE geohash6 = :cell` and filter by distance. A user reports that the café 30 metres away never appears.
- Explain, and give the standard fix.
- For a 2 km radius, compare precision 5 with the centre-plus-neighbours rule against a precision-6 covering set. Show the over-fetch arithmetic.
- What changes at high latitudes, and what must always happen after the cell lookup?

**K6. Density skew.** A 1 km radius returns 5,000 restaurants in Manhattan and none in rural Wyoming. The current code doubles the radius and retries until it has 20 results.
- What does that do to p99 latency and why?
- Give two designs that answer in a single query.
- How should ranking treat a business with a 5.0 rating from one review against one with 4.6 from 800?
- For a zoomed-out map viewport containing 50,000 matches, what do you return?

**K7. Model re-run.** A new spam model ships. A job publishes 300 million `RescoreRequested` messages to the same topic the live reviews use.
- How long are live reviews delayed, with arithmetic?
- Redesign the lanes, the partition key, and the consumer for the bulk path.
- A decision from the old model is retried and arrives after the new model's decision. A human moderator's override arrives between two model decisions. What is the precedence rule and where is it enforced?

**K8. [Staff] Propagating rating changes.** The re-run flips 2% of reviews.
- How many rating changes is that, how many search-document updates do they cause, and what does that do to the search cluster if applied naively?
- How do you coalesce them, and how do projections stay correct when updates arrive out of order? (Sync mechanics are topic 28; give only what is specific to ratings.)
- Business owners will see ratings move overnight. What do you owe them, operationally and as a rollout plan?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Maintains the rating with `count + 1` on an event; searches one geohash cell; runs the ML call inside the request with no timeout; shards a 1 TB table by reflex |
| Senior | Histogram updated by a state-derived delta under a row lock; two-tier chain with budgets and failure modes; neighbour cells plus exact distance filter; separate live and bulk lanes; correct executor semantics |
| Staff | All of the above plus: argues for the in-transaction aggregate over an event-driven one and proves the repair is race-free; versioned, re-runnable decisions with a precedence rule; refuses unnecessary sharding and geo-routing; plans the model rollout (shadow, throttled, coalesced, reversible) and the review-bombing response as product behaviour, not only code |
