# 18 — Problem: Ad Click Aggregation and Billing (Google)

**Self-test sheet. No answers here.** Reference guide: `18-solution-ad-click-aggregation.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** duplicate clicks and the real scope of "exactly-once"; late events and watermarks; hot keys (one ad taking a large share of traffic); aggregation state that outgrows the heap and the GC behaviour of windowed workloads.
**Patterns under test:** Lambda versus Kappa, Strategy (deduplication), idempotent "totals with revisions" sinks.
**Cross-references:** outbox and rebalance mechanics (01), ledgers and adjustments (02), poison records (04), Kafka transactions primer (08).

---

## 1. Business and scale context

### Problem statement

You own the **click aggregation pipeline** for a pay-per-click ads platform. Every ad click passes through a click-tracking redirect server, which logs the click and redirects the user to the advertiser. Your pipeline turns that log into:

1. **Per-ad, per-minute aggregates** (clicks, cost) for advertiser dashboards, sliceable by a few dimensions (country, device).
2. **Running spend per campaign** for budget pacing (stop or slow serving when the daily budget is nearly spent).
3. **Billable totals** from which invoices are produced. Advertisers pay per valid click, so a double-counted click is an overcharge and a dropped click is lost revenue for the platform and its publishers.

Fraud scoring is another team's service; you consume its verdicts. Ad serving and the auction are out of scope.

### Scale

| Metric | Value |
|---|---|
| Clicks per day | 5 billion (average 5e9 / 86,400 = about 58,000/s) |
| Peak click rate | 300,000/s (about 5x average) |
| Raw click event | about 500 bytes |
| Peak ingest bandwidth | 300,000 x 500 B = 150 MB/s |
| Raw storage | 5e9 x 500 B = 2.5 TB/day; x 365 x 5 = about 4.6 PB over 5 years before replication and compression |
| Active ads / campaigns / advertisers | 50 million / 10 million / 5 million |
| Distinct ads clicked in a given minute | about 400,000 on average |
| Ad-minute aggregate rows | 400,000 x 1,440 = 576 million/day; at 100 B each = about 58 GB/day, about 105 TB over 5 years |
| Largest single ad during an event | 8% of peak traffic = 24,000 clicks/s |
| Technical duplicate rate (retries, double clicks) | 1–3% of events |
| Events arriving more than 30 s out of order | about 0.5% normally; up to 100% for a region during a network incident |

### Functional requirements

1. Count each valid click exactly once per ad per one-minute window, by **event time** (when the click hit the redirect server).
2. Deduplicate: the same `click_id` is one click however many times it is delivered; repeated clicks by the same user on the same ad within a short interval are one billable click.
3. Serve dashboards: clicks and cost per ad for any time range, with country and device breakdowns; top-N ads per advertiser.
4. Provide running campaign spend to the pacing service.
5. Produce billable totals; correct them when late data, fraud verdicts, or bugs change the answer; keep an audit trail of every correction.

### Non-functional requirements

1. Dashboard freshness: a click is visible in its minute aggregate within 3 minutes at p99.
2. Pacing freshness: campaign spend no more than 10 seconds behind at p99.
3. Billing accuracy: stream totals within 0.01% of the reconciled truth per advertiser per day; invoices use reconciled numbers.
4. The click redirect adds no more than 20 ms at p99 and must keep working when the pipeline is down.
5. No click acknowledged by the redirect server may be silently lost; any loss must be measurable.

---

## 2. Architecture and scale pressure tests

**A1. Where to aggregate.** Dashboards could query raw clicks in an OLAP store, or read pre-aggregated rows. With the numbers above, estimate both for "clicks per day for one advertiser's 2,000 ads over 90 days". Which aggregates do you pre-compute, at which grain, and where does each of the three outputs (dashboard, pacing, billing) live?

**A2. Lambda versus Kappa.** Describe both architectures for this problem. What goes wrong in practice with each? Which do you choose, and what role, if any, does a batch job still play?

**A3. The redirect path.** The click tracker must log the click and return a 302 within 20 ms. Do you wait for the Kafka acknowledgement before redirecting? What happens to clicks when Kafka is unreachable for five minutes? What can still be lost in your design, and in which direction does the error go (over- or under-billing)?

**A4. Single points of failure.** Walk the pipeline from redirect server to invoice. For each component, what stops when it fails, and what is the blast radius? In particular: the stream job is down or stuck for 20 minutes. What happens to dashboards, pacing, and billing, and what does each consumer do in the meantime?

**A5. Freshness versus correctness.** The three outputs have different needs. State, for each, the guarantee you give (latency, completeness, whether the number can later change) and how that shapes the delivery mechanism.

**A6. Budget pacing under lag.** A campaign has 50 units of budget left and is spending 2 units/s. Spend data reaching the pacing service is 10 seconds old on a good day and 3 minutes old during an incident. Quantify the over-delivery in both cases. Who pays for it? Design pacing so that the lag matters less.

**A7. [Staff] Multi-region.** Clicks land in five regions. Compare (a) mirroring all raw clicks to one region and aggregating there with (b) aggregating per region and combining. A region loses its link to the others for two hours and then reconnects. Trace what happens to watermarks, late data, and the published aggregates in each design.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Dedup map on the heap.** The first implementation was a Spring Kafka consumer group (32 pods, 8 GB heap each) with:

```java
private final ConcurrentHashMap<String, Long> seen = new ConcurrentHashMap<>();   // clickId -> first-seen millis

@KafkaListener(topics = "clicks.raw", groupId = "click-dedup")
public void onClick(Click c) {
    if (seen.putIfAbsent(c.clickId(), c.serverTsMillis()) == null) {
        downstream.send("clicks.deduped", c.adId(), c);
    }
}

@Scheduled(fixedRate = 60_000)
void evict() { long cutoff = System.currentTimeMillis() - 3_600_000; seen.values().removeIf(ts -> ts < cutoff); }
```

- Estimate the memory per pod at average load and during the peak hour. Show the per-entry arithmetic.
- Describe the failure sequence as the peak hour approaches.
- Memory is not the worst problem with this code. Name two correctness bugs that exist even with infinite heap.
- What replaces it?

**J2. GC and windows.** The stream job initially kept window state on the JVM heap (32 GB, G1). Every minute, shortly after windows fire, there are multi-second pauses and checkpoint timeouts, although the live set is only about 6 GB.
- Why is a one-minute windowed aggregation a bad fit for a generational collector's assumptions?
- What would you look at in the GC log to confirm it?
- Give three fixes with their costs.

**J3. Buffering versus incremental aggregation.** A teammate implements the window with a function that receives an `Iterable` of all the window's clicks and counts them. State size and checkpoint time grow 100-fold, and the task handling the 8% ad falls over at window close.
- Explain with numbers.
- What is the correct construction, and what do you do for "unique users who clicked", which is not a simple sum?

**J4. High-cardinality dimensions.** Product asks for breakdowns by country, device, browser, and then "also ZIP code and the raw user-agent string". The aggregation key becomes `(ad, minute, country, device, browser, zip, userAgent)`.
- What happens to state size, sink write rate, and the downstream store? Give the limiting case.
- What metric tells you an aggregation has stopped aggregating?
- What guardrails do you put in the pipeline, and where should arbitrary slicing be served from instead?

**J5. Strategy for deduplication.** There are at least three kinds of duplicate: the same event delivered twice, the same `click_id` logged twice by the client or tracker, and a user clicking the same ad repeatedly.
- Design a `DedupStrategy` abstraction and three implementations.
- A colleague proposes a Bloom filter to cut state by 10x. Which way does its error go, who is harmed, and when is it acceptable?
- How long must dedup state be kept, and what catches duplicates that arrive after that?

**J6. The sink consumer.** A Spring Boot service consumes `clicks.agg.1m` (about 400,000 records/minute, bursty at minute boundaries) and upserts into PostgreSQL using `repository.saveAll(entities)` inside `@Transactional`. It cannot keep up: 5,000 records take about 5 seconds.
- Explain why, statement by statement.
- Rewrite the write path. What must you do to a batch before sending it as one multi-row upsert?
- In what order do you commit the database transaction and the Kafka offsets, and why is the other order wrong?

**J7. [Staff] Checkpoints under backpressure.** During the 8% event, checkpoint duration climbs from 5 seconds to the 10-minute timeout and checkpoints start failing. The aggregate topic goes silent even though the job is "running".
- Why do checkpoints slow down under backpressure?
- Why does the output topic go silent, and what does a consumer using `read_committed` see?
- What is the danger if the outage of checkpoints outlasts the producer's transaction timeout?
- What do you change?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Partition key for the raw topic.** `clicks.raw` has 512 partitions. Compare `ad_id`, `click_id`, and `user_id` as the key. With `ad_id`, compute what happens to the partition holding the 8% ad at peak, and explain why one lagging partition delays results for *every* ad.

**K2. Hot key inside the stream job.** Even with a uniform Kafka key, the job must eventually group by `ad_id`. Show how two-stage aggregation with a salted key removes the hot spot. What are the correctness traps (non-deterministic salts, window re-firings, non-additive metrics)?

**K3. Watermarks and late events.** Your watermark is "maximum event time seen minus 30 seconds", and windows accept late data for 10 minutes after they close.
- A click arrives 3 minutes late. A click arrives 20 minutes late. What happens to each?
- One partition receives no data for several minutes (broker leader election). What happens with and without idleness detection, and what is the hidden cost of idleness detection?
- How do you choose the 30 seconds and the 10 minutes? What does each cost?
- Why is "event time" here the redirect server's clock and not the device's?

**K4. What exactly-once covers.** The job reads Kafka, keeps state, and writes aggregates to Kafka with an exactly-once sink.
- State precisely what is guaranteed and by what mechanism.
- List four things this guarantee does **not** cover in this system.
- What latency does it add and why?
- Aggregates carry a revision number. Explain how an at-least-once sink can leave the database permanently wrong with a revision guard, and two ways to prevent that.

**K5. Duplicate taxonomy.** Enumerate every way a single user click can be counted twice between the browser and the invoice, and name the mechanism that stops each.

**K6. Idempotent aggregate upserts.** Design the table and the write for ad-minute totals.
- Why "totals with a revision" and not "increment by delta"?
- Give the exact SQL guard.
- The table receives 576 million rows a day. How do you partition, index, and expire it?
- What is the equivalent mechanism in a columnar OLAP store?

**K7. [Staff] Reconciliation.** A nightly batch job recomputes aggregates from the raw click archive.
- What do you compare, at what grain, and with what thresholds?
- List the legitimate reasons the batch result differs from the stream result, and the illegitimate ones.
- Which number is the truth for invoicing, and how are differences recorded?
- Both paths read the same raw log. What class of error can this reconciliation never detect, and what independent source closes the gap?

**K8. [Staff] Reprocessing.** A bug in cost calculation has produced wrong `cost_micros` for the last three days. Describe the backfill end to end: where you read from, how the corrected results replace the old ones without double counting, what happens to the live job meanwhile, how dedup state behaves when replaying at 10x real time, and what you do about invoices already issued.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Says "Kafka exactly-once" solves duplicate clicks; keys the topic by `ad_id` without considering skew; increments counters in the database; keeps dedup state in a heap map; cannot say what happens to a late event |
| Senior | Distinguishes delivery duplicates from business duplicates; correct watermark and allowed-lateness behaviour; salted two-stage aggregation; totals-with-revision upserts; state off the heap with the arithmetic to justify it; batch upserts with commit-then-offset ordering |
| Staff | All of the above plus: explains why one slow partition stalls the global watermark; knows where the exactly-once boundary ends and what the transaction timeout can cost; treats reconciliation as an independent control with an independent source; designs reprocessing and invoice corrections as append-only adjustments; chooses different guarantees for dashboard, pacing, and billing and defends each |
