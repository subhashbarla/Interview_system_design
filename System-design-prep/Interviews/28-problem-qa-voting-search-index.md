# 28 — Problem: Q&A Voting and Search Indexing (Quora)

**Self-test sheet. No answers here.** Reference guide: `28-solution-qa-voting-search-index.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** dual-write between the database and the search index, stale writes winning in the indexing pipeline (ordering, deletes, multi-source documents), bulk-indexing backpressure and partial failures, reindexing without downtime.
**Patterns under test:** CDC to search (thin events plus refetch), CQRS.
**Owned elsewhere (cross-reference only):** outbox and CDC mechanics (01), idempotent consumers (01, 02), poison pills and dead-letter topics (04), counter aggregation and hot counter rows (21), cache stampede (06), invalidation races and leases (16).

---

## 1. Business and scale context

### Problem statement

You own **content search and the vote path** for a question-and-answer site. Questions, answers, users, and votes live in a relational system of record. A search cluster (Elasticsearch or OpenSearch) serves full-text search over questions and answers, ranked by text relevance combined with an answer-quality score derived from votes. Your job is to keep the search index a faithful, timely projection of the database — through edits, deletes, vote storms, author renames, and mapping changes that require rebuilding the whole index while the site stays up.

### Scale

| Metric | Value |
|---|---|
| Monthly visitors | 300 million; daily active 30 million |
| Page views | 30M x 15 = 450 million/day (average 5,200/s, peak 20,000/s) |
| Search queries | 60 million/day (average 700/s, peak 3,000/s); 80% question-title search, 20% answer full-text |
| Corpus today | 150 million questions, 500 million answers |
| New content | 100,000 questions/day, 300,000 answers/day; 1 million edits/day (content changes: about 16/s average, 100/s peak) |
| Votes | 50 million/day (average 580/s, peak 3,000/s) |
| Indexed document size | answer about 6 KB (source plus inverted index), question about 1.5 KB |
| Index size today | answers 500M x 6 KB = 3.0 TB; questions 150M x 1.5 KB = 225 GB (primaries, before replicas) |
| Corpus in 5 years | 500M + 300K x 365 x 5 = about 1.05 billion answers (6.3 TB); about 330 million questions |
| Votes in 5 years | 50M x 365 x 5 = about 91 billion rows; at about 100 B with index, about 9 TB |

### Functional requirements

1. A user has at most one vote per answer: up, down, or retracted; it can be changed.
2. Each answer has a quality score computed from votes; answers on a question page and in search results are ordered using it.
3. Full-text search over question titles and answer bodies; results show question title, answer snippet, author name.
4. Edits, deletions (by author, moderator, or legal takedown), and author renames are reflected in search.
5. Mapping or analyzer changes can be rolled out without search downtime.

### Non-functional requirements

1. Search latency p99 under 300 ms; vote write p99 under 100 ms.
2. Indexing lag (commit to searchable) p99 under 10 seconds for content; score changes may lag up to 1 minute.
3. Deleted content disappears from search results within 60 seconds, and from takedowns effectively immediately.
4. Search being slow or down must never fail or slow a write to the system of record.
5. The index must be provably convergent: after any incident, it can be repaired or rebuilt from the database.

---

## 2. Architecture and scale pressure tests

**A1. Index layout.** How many indices, how many shards each, and why? Show the sizing arithmetic for today and say what happens in year 3. Would you use custom routing (for example by `question_id`)?

**A2. What goes in the document.** The answer document could embed the question title, author name, author credential, topic names, vote counts, and the quality score. For each, decide: denormalise into the document, store only an id and hydrate at read time, or keep it out of search entirely. What rule are you applying?

**A3. Single points of failure.** Walk the indexing path (database to searchable) and the serving path. For each component, what breaks and how do you notice? Which failure is silent?

**A4. Consistency.** A user posts an answer and immediately searches for it. A moderator deletes an answer and it still shows in results 30 seconds later. Which of these do you fix, and with what mechanism that does not depend on the index being up to date?

**A5. Latency versus throughput.** Which search-cluster settings trade indexing throughput against search freshness and query latency? What changes between steady state and a bulk load? Why does heavy indexing hurt query p99?

**A6. Viral question.** One question receives 2,000 votes/s across its top answers for an hour and 5,000 page views/s. Trace what this does to the vote table, the score, the page cache, and the search index if each layer is naive. Which protections matter most?

**A7. [Staff] Losing the search cluster.** The cluster is lost (bad upgrade, corrupted cluster state). How long does a rebuild from the database take at this corpus size, and what do users get meanwhile? What do you build in advance to make the recovery hours instead of days?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The dual write.** Production code:

```java
@Transactional
public Answer editAnswer(long answerId, String newBody) {
    Answer a = answerRepo.findById(answerId).orElseThrow();
    a.setBody(newBody);
    answerRepo.save(a);
    searchClient.index(AnswerDoc.from(a));       // HTTP call to the search cluster
    return a;
}
```

- Enumerate the failure interleavings and the resulting divergence in each direction.
- The team "fixes" it with `@TransactionalEventListener(phase = AFTER_COMMIT)` that indexes asynchronously. What two problems remain? Describe concretely how two concurrent edits leave the index stale forever.
- What else is wrong with the original beyond consistency?

**J2. The bulk response.** The indexer does this:

```java
BulkResponse resp = es.bulk(request);     // no exception thrown
ack.acknowledge();                         // commit Kafka offsets
```

A week later a reconciliation script finds 0.4% of documents missing or stale.
- Explain why no exception does not mean success.
- For each of HTTP item statuses 409, 429, 400, and 503, say what it means here and what the indexer should do.
- Which of these is "success" in a pipeline that uses external versioning, and why?

**J3. Backpressure.** During a catch-up after an outage the indexer pulls 20,000 events/s from Kafka; the cluster can index 6,000 docs/s. The first implementation used an asynchronous bulk helper with unlimited concurrent requests and committed offsets when records were handed to it.
- What happens to the cluster, to the indexer's heap, and to correctness?
- Design the flow control: where is the bound, what slows down, and when are offsets committed?
- Rejected items are retried immediately in a loop. Why does that make the incident worse, and what replaces it?

**J4. Memory.** The backfill job loads answers with `answerRepo.findAll(PageRequest.of(page, 10_000))` and sends each page as one bulk request. It dies with `OutOfMemoryError` on some pages, gets HTTP 413 on others, and slows down as `page` grows.
- Explain all three symptoms.
- Rewrite the read side and the batching rule.

**J5. Cache serialization cost.** The question page is cached in Redis as one value: the question plus its top 50 answers, bodies, author cards, and vote counts, serialized by `RedisTemplate` with its default serializer. Profiling at 20,000 page views/s shows 35% of CPU in serialization and a high allocation rate; the cache hit ratio is poor on popular questions.
- What is wrong with the default serializer?
- Why is the hit ratio poor precisely on popular questions?
- Redesign what is cached and how it is encoded.

**J6. Pattern selection: how does the index learn about changes?** Compare (a) dual write from the service, (b) transactional outbox carrying the full document, (c) CDC on the base tables producing thin "entity changed" events with the indexer refetching current state. Which do you choose for a denormalised search document and why? Where is the CQRS boundary, and which queries must never go to the search cluster? [Staff] A new team adds a write path (a batch job that fixes author names with raw SQL). Which option still works?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Vote uniqueness and deltas.** A user double-taps upvote; two requests arrive 3 ms apart. Another user switches from down to up.
- Give the schema and the constraint that enforces one vote per user per answer.
- The service must also emit the score delta (+1, -1, +2, ...). Show how a read-then-write implementation double-counts, and give SQL that returns the previous value atomically.
- Why are retracted votes stored rather than deleted?

**K2. Ranking score updates.** Every vote changes an answer's score, and the score is a field in the search document.
- What does "updating one numeric field" cost inside the search engine?
- At 3,000 votes/s, what do you do so the index is not rewritten 3,000 times a second?
- A colleague proposes the partial-update API for scores while the content indexer uses external versioning. What goes wrong?
- [Staff] When is it better to keep the score out of the index entirely?

**K3. Stale writes winning.** Events are keyed by document id, yet an old version of a document ends up in the index after a newer one. List the ways this happens, then design the guard. What exactly is the version for a document assembled from an answer row, its question row, its author row, and its stats row?

**K4. Deletes.** A deleted answer reappears in search an hour after deletion.
- Explain how, given external versioning was in use.
- Design deletes so they cannot be undone by a late write.
- How do you meet the "takedown is effectively immediate" requirement when the pipeline has lag?

**K5. Denormalisation fan-out.** A prolific author with 12,000 answers changes their display name. A topic with 2 million questions is renamed.
- What happens in the pipeline for each?
- How do you stop a fan-out from delaying ordinary edits?
- Which of the two should never have been a fan-out at all?

**K6. Reindex without downtime.** The `body` analyzer must change, which requires a new index.
- Give the full procedure: aliases, how live writes reach both indices, how the backfill is sourced, and how backfill and live writes cannot overwrite each other incorrectly.
- What do you verify before switching reads, and how do you roll back?
- What settings differ during the load?
- Where can a delete be lost during this procedure?

**K7. Refetching from where?** The indexer refetches current state when it receives a change event. Reading from replicas would spare the primaries.
- An event says answer 42 reached version 7; the replica returns version 6. What do you do?
- Why is that check not sufficient for a document built from rows in two different databases?
- What do you choose and what does it cost?

**K8. [Staff] Proving convergence.** How do you measure index drift continuously, repair it, and bound it? The CDC connector is re-snapshotted and emits 650 million events. What keeps live edits fresh during the flood?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Indexes from the request thread inside the transaction; treats a bulk call that did not throw as success; reindexes by "stopping writes for a while"; updates the index on every vote |
| Senior | CDC-driven indexer with external versioning; correct per-item bulk handling and bounded retries; alias-based reindex with dual writes and versioned backfill; coalesced score updates; atomic vote upsert |
| Staff | All of the above plus: thin events and refetch for multi-source documents with a defensible version scheme; tombstones against delete resurrection; serving-time hydration as the safety net; fan-out lanes; drift measurement and reconciliation; rebuild-time arithmetic and a recovery plan that does not depend on the lost cluster |
