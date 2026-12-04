# 22 — Problem: Member Activity Event Pipeline (LinkedIn)

**Self-test sheet. No answers here.** Reference guide: `22-solution-activity-event-pipeline.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** schema evolution breaking consumers, log compaction semantics (stale and resurrected keys, lost tombstones), reprocessing from offsets and derived-store rebuilds, partition-count changes.
**Patterns under test:** Schema Registry (data contracts), Adapter (versioned events), idempotent projection.
**Owned elsewhere, cross-reference only:** outbox and rebalance storms (01), poison pills and dead-letter topics (02, 04), hot keys (03, 07), GC and allocation pressure (06), Kafka transactions (08).

---

## 1. Business and scale context

### Problem statement

You own the **Activity Events platform**. Every member action — page view, profile view, search, feed impression, click, connection request — is emitted as an Avro event to Kafka by roughly 500 services through a shared tracking library. Dozens of teams consume those events. You also own one consumer end to end: **"Who viewed your profile" (WVYP)**, a derived store built from `ProfileViewEvent`, which must respect each viewer's privacy setting (a viewer in private mode appears as anonymous). Privacy settings live in a **compacted** topic, `member-privacy-settings`, keyed by member id.

Every derived store on the platform must be **rebuildable** from events: when a projection has a bug, you fix the code and replay.

### Scale

| Metric | Value |
|---|---|
| Members | 1 billion; 150 million daily active |
| Activity events (all types) | 50 billion/day (average 580,000/s, peak 1.5 million/s) |
| Average event size (Avro binary) | 400 bytes |
| Kafka ingress | average 232 MB/s, peak 600 MB/s |
| Kafka storage, 7-day retention, RF 3 | 50B x 400 B = 20 TB/day; x 3 x 7 = 420 TB |
| Lake storage, 5 years | 20 TB x 365 x 5 = 36.5 PB raw Avro; about 7 PB columnar at 5:1 |
| Profile views | 600 million/day (average 7,000/s, peak 20,000/s) |
| WVYP derived store, 90-day window | 600M x 90 = 54 billion rows x 100 B = about 5.4 TB before replication |
| WVYP reads | peak 15,000/s |
| Privacy settings topic | about 50 million non-default keys x 100 B = 5 GB compacted |
| Event schemas | about 3,000 subjects, 40 schema changes per day |

### Functional requirements

1. Any service can emit a typed event; any team can consume it without coordinating a deploy with the producer.
2. Schemas evolve continuously. A schema change must never break an existing consumer, and must never make historical data unreadable.
3. WVYP shows who viewed a member's profile in the last 90 days, newest first, honouring private mode.
4. A member who deletes their account disappears from every derived store and from the settings topic within 30 days.
5. Any derived store can be rebuilt, fully or for a time range, without double-counting and without re-sending notifications.

### Non-functional requirements

1. Producer overhead on the request path: under 1 ms p99, and never blocking a user request.
2. End-to-end freshness for WVYP: p99 under 10 seconds.
3. Event loss for analytics-tier events under 0.01%, and **measurable**; zero loss for billing-tier events.
4. A full WVYP rebuild completes in under 4 days.
5. Schema registry outage must not stop steady-state producing or consuming.

---

## 2. Architecture and scale pressure tests

**A1. Topic and key design.** Compare one topic per event type, one firehose topic, and one topic per producing team. Which subject naming strategy goes with your choice? For `ProfileViewEvent`, should the key be the viewer or the viewee? Consider a celebrity profile, the privacy join, and what ordering WVYP actually needs.

**A2. Capacity.** Size the cluster: brokers, disk, and partition count for the busiest topic (feed impressions, 800,000/s peak) and for `ProfileViewEvent`. Show the arithmetic and say which resource is the binding constraint.

**A3. Single points of failure.** The schema registry goes down for 40 minutes. Exactly which producers and consumers fail, and which keep working? Where does the registry itself store schemas, and what single misconfiguration there makes every historical event undecodable?

**A4. Durability versus latency.** Page-view tracking and ad-billing events flow through the same library. Which producer settings differ by tier, and how do you **prove** the loss rate for the cheap tier instead of assuming it?

**A5. The privacy join.** WVYP must show "anonymous" for viewers in private mode. Compare (a) stamping the flag at the source, (b) a stream-table join against the compacted settings topic, and (c) a lookup at read time. What does each do when the setting changes after the view, and what does each do during a replay six weeks later?

**A6. Latency versus throughput.** The lake sink and the WVYP projector read the same topic with opposite goals. Which producer and consumer settings does each care about, and what does each give up?

**A7. [Staff] Two data centres.** Events are produced into a local cluster in each data centre and mirrored into an aggregate cluster. The WVYP projector must fail over between data centres. Why can it not reuse its committed offsets on the other side? What ordering and duplication guarantees survive mirroring, and how must the projector be written as a result?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Deserialization cost.** A firehose consumer at 800,000 events/s burns 14 cores, and a flame graph shows 70% of CPU in Avro decoding, `Utf8` to `String` conversion, and `GenericRecord.get(String)`. The handler uses four of the event's sixty fields and logs `record.toString()` at debug level.
- Where does the time go, and which fixes matter most, in order?
- `GenericRecord` versus `SpecificRecord` versus a projected reader schema: what does each cost?
- How does this turn into a GC problem (cross-reference 06) and how do you confirm it?

**J2. Registry client behaviour.** A canary pod built from a feature branch is deployed to production. Minutes later, a downstream team's consumers start failing on events from that pod only. Separately, another service fails every `send()` for the first minutes after a registry outage despite "caching schemas".
- What do `auto.register.schemas` and the client-side schema cache actually do?
- What should production producers be configured with, and what should happen at startup?
- What does the Confluent wire format put in front of every Avro payload?

**J3. Consumer thread model and a silent data-loss bug.** The WVYP listener:

```java
@KafkaListener(topics = "ProfileViewEvent", groupId = "wvyp-projector", concurrency = "32")
public void onEvent(ProfileViewEvent e) {
    cassandra.executeAsync(insertView.bind(e.getVieweeId(), /* ... */));   // returns immediately
}
```

The topic has 64 partitions and there are 8 pods. After a Cassandra brown-out, WVYP is missing about 2 million views, yet consumer lag was zero throughout.
- Why were the views lost, and why did lag look healthy?
- What does `concurrency = 32` on 8 pods do with 64 partitions?
- A teammate fixes throughput by sharing one `KafkaConsumer` across a thread pool. What happens?
- Write the correct shape: bounded in-flight writes, commit only after success.

**J4. Adapter for versioned events.** `ProfileViewEvent` v1 has `viewerId` and `timestamp` in epoch **seconds**. v2 renames to `viewerMemberId`, replaces the time with `viewedAtMs` (epoch milliseconds), and adds a `source` enum. Both versions exist in the topic and in the lake.
- Which of these changes can Avro schema resolution absorb, and which can it not?
- Design the Adapter layer so that handlers see one domain type regardless of version. Show the interface and one adapter.
- How does the consumer know which adapter applies to a given record?

**J5. Generated classes and deploy order.** Consumers use `specific.avro.reader=true` with classes generated from v2. Then the producer ships v3, which (i) adds an optional field, (ii) adds a new symbol `QR_CODE` to the `source` enum, and (iii) drops a field the consumer's class still declares without a default.
- What happens at the consumer for each of the three changes?
- Under `BACKWARD` versus `FORWARD` compatibility, who must deploy first?
- Where do failed records go (cross-reference 04), and why is dead-lettering an entire day of events not an acceptable recovery?

**J6. [Staff] The tracking library as a product.** 500 teams embed your producer library. Describe the defaults and guard rails you ship so that one team's mistake cannot break another team's consumers or a user-facing request: send behaviour under broker trouble, required envelope fields, schema registration, ownership, and deprecation.

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Compatibility modes.** For each change, say whether it passes under `BACKWARD`, `FORWARD`, and `FULL`: add a field with a default; add a field without a default; remove a field that had no default; rename a field; widen `int` to `long`; add an enum symbol.
- What does "transitive" add, and why does a platform that promises replay need it?
- Which mode do you set globally and why?

**K2. A breaking change in production.** A producer team set their subject's compatibility to `NONE` "temporarily" and shipped the v2 rename from J4 without aliases. For six hours WVYP wrote rows with `viewer_id = 0`.
- How do you detect this in minutes rather than hours?
- The bad rows are in the derived store and the v2 events are in the topic. What is the recovery plan, step by step?
- What prevents the next one?

**K3. Compaction semantics.** State precisely what a compacted topic guarantees and what it does not. Cover: which records are eligible for cleaning, what happens to offsets, whether a reader can see superseded values, tombstones and how long they live, null keys, and which topic settings control all of this.

**K4. Deleted members who come back.** After an account deletion, a tombstone is written to `member-privacy-settings`. Weeks later, a newly deployed consumer instance still shows the deleted member's settings, and a different consumer that was paused for two days never learned of the deletion.
- Explain both, separately.
- How should a consumer bootstrap from a compacted topic before serving?
- How do you guarantee the 30-day erasure requirement on a compacted topic?

**K5. Partition-count change.** Traffic doubled; someone runs `--alter --partitions 128` on `ProfileViewEvent` (was 64) and on `member-privacy-settings` (was 64) during business hours.
- What happens to existing data, to per-key ordering, to the stream-table join, and to the compacted topic's correctness?
- Why can you not undo it?
- Describe the safe procedure for changing partition count on (a) an ordinary event topic and (b) a compacted topic.

**K6. Reprocessing from offsets.** A projector bug wrote wrong `source` values for three days. You fix the code and need to replay.
- Compare resetting the live group's offsets with running a new group into a new table. What does an upsert-based replay fix and what does it leave behind?
- What happens on the brokers when a consumer reads three-day-old data at full speed, and how do you protect live traffic?
- How do you stop the replay from re-sending "someone viewed your profile" notifications?
- Estimate the replay duration.

**K7. Idempotent projection.** Design the WVYP table and write path so that processing the same event twice, or an old event after a newer one, leaves the store correct.
- Primary key, clustering, TTL.
- Why are counters the trap, and what do you use instead?
- A replayed event written today with a 90-day TTL outlives its window. Fix it.
- What happens with a profile that receives a million views in a day?

**K8. [Staff] Full rebuild beyond Kafka retention.** Kafka holds 7 days; WVYP needs 90. Rebuild the entire store after a corruption.
- What are the sources, and how do you stitch them without a gap or an overlap that matters?
- Show the time budget arithmetic against the 4-day requirement.
- How do you verify the rebuilt store before cutting reads over, and how do you cut over?
- What should have been designed in advance to make this routine?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Avro handles schema changes"; treats a compacted topic as a deduplicated table; proposes increasing partitions as a routine fix; replays by "resetting offsets" with no thought for side effects or broker impact |
| Senior | Correct compatibility matrix and deploy order; explains tombstone retention and bootstrap-to-end; knows key-to-partition mapping changes and its consequences; commit-after-write consumer; idempotent table design with event-time TTL |
| Staff | All of the above plus: transitive compatibility tied to replay, non-deterministic joins on replay, blue/green derived stores with verification, lake-plus-tail stitching, loss auditing by tier, offset non-portability across clusters, and governance that makes breaking changes impossible rather than discouraged |
