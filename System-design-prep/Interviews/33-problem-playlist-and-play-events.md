# 33 — Problem: Playlists and Play-Count Events (Spotify)

**Self-test sheet. No answers here.** Reference guide: `33-solution-playlist-and-play-events.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** concurrent collaborative playlist edits corrupted by position-based updates; duplicate offline plays inflating royalty counts; late plays arriving after an accounting period has closed; an ingestion batching executor that acknowledges before data is durable.
**Patterns under test:** Command / operation log, Strategy (conflict resolution).
**Owned elsewhere (cross-reference only):** fractional rank generation (09), watermarks and stream aggregation (18), lake sink commits (12), outbox (01), Kafka transactions (08).

---

## 1. Business and scale context

### Problem statement

You own two systems that share a product but have opposite consistency needs.

**Playlist Service.** Users create playlists, add, remove and reorder tracks, and may mark a playlist collaborative so that several people edit it at once. Mobile clients edit offline and replay their edits on reconnect, sometimes weeks later. Every follower's device must converge on the same order.

**Play Accounting.** Every play is reported by the client. A play of at least 30 seconds is a royalty-bearing stream. Counts per track, country and product feed monthly statements to rights holders, so the count must be defensible: no play counted twice, none silently dropped. Devices can play downloaded tracks offline for up to 30 days and upload those plays in bulk when they reconnect. The same data also drives a public, near-real-time play counter where approximate is fine.

### Scale

| Metric | Value |
|---|---|
| Daily active users | 250 million |
| Plays per day | 250M x 25 = 6.25 billion (average 72,000/s, peak 200,000/s) |
| Plays per month | about 187 billion |
| Offline plays | 8% = 500 million/day, uploaded in bursts |
| Lateness of offline plays (assumed) | 90% within 24 h, 99% within 7 days, 99.9% within 30 days |
| Play event size | about 400 bytes |
| Raw play storage, 5 years | 6.25B x 400 B x 365 x 5 = about 4.6 PB before replication |
| Playlists | 4 billion, average 40 items, hard cap 10,000 items |
| Playlist item rows | 160 billion |
| Playlist edit operations | 150 million/day (average 1,700/s, peak 6,000/s) |
| Playlist reads | peak 150,000/s |
| Largest follower count on one playlist | 35 million |

### Functional requirements

1. Add, remove, move tracks in a playlist; rename it. The same track may appear more than once.
2. Concurrent and offline edits from several collaborators converge to one order on every device, with no edit applied to the wrong track.
3. Retried edits are applied once.
4. Ingest play reports in batches; a play acknowledged to the client is never lost.
5. Produce royalty-grade stream counts per track, country, product and month; produce an approximate public counter within a minute.
6. A closed monthly statement is never changed; later corrections appear as explicit adjustments.

### Non-functional requirements

1. Playlist edit p99 under 150 ms; playlist read p99 under 50 ms.
2. Play ingestion availability 99.95%; the client retries, so brief unavailability is tolerable, loss is not.
3. Royalty counts: zero duplicates, measured loss under 0.01%, every figure reproducible from immutable inputs.
4. Public counter lag under 60 seconds.

---

## 2. Architecture and scale pressure tests

**A1. Two systems, two guarantees.** State, for each of these, the consistency and durability guarantee you will give and why: a playlist edit; a playlist read by a follower; a play report at ingestion; the public play counter; the monthly royalty count. Which of them, if any, need a synchronous transactional store on the request path?

**A2. Playlist storage and the 35-million-follower playlist.** How do you shard 160 billion item rows? An editorial playlist with 35 million followers is updated every Friday. Describe what happens on write and on read, and what you must not do.

**A3. Play ingestion capacity.** Size the ingestion tier, the Kafka topic (partitions, retention, storage) and the partition key for 200,000 plays/s peak. Why is `track_id` a poor key on an album release night?

**A4. Where can a play be lost, and where can it be doubled?** Walk a play from the moment the track ends on a phone to the monthly statement. List every hop at which it can be lost and every hop at which it can be duplicated. How do you *measure* end-to-end loss rather than assume it is zero?

**A5. One pipeline or two?** The public counter wants seconds of latency; the royalty count wants completeness. Argue for or against serving both from one streaming job.

**A6. When can a month be closed?** Rights holders want statements early. Offline plays for the month keep arriving for 30 days. What are the options and what do you choose?

**A7. [Staff] Multi-region.** Collaborators on one playlist are in Stockholm and São Paulo; play reports arrive at whichever region is nearest. Design region placement for both systems. A region fails with asynchronous replication: what is lost in each system and how is it recovered?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Acknowledge-then-buffer.** The ingestion gateway:

```java
@PostMapping("/v1/plays:batch")
public ResponseEntity<Void> ingest(@RequestBody PlayBatch batch) {
    buffer.addAll(batch.plays());                 // ConcurrentLinkedQueue<ClientPlay>
    return ResponseEntity.accepted().build();     // 202; the client deletes its local copy
}

@Scheduled(fixedDelay = 2000)
void flush() {
    List<ClientPlay> chunk = drain(buffer);
    chunk.forEach(p -> kafkaTemplate.send("plays.raw", key(p), p));
}
```

80 pods, 200,000 plays/s at peak, two rolling deploys a week.
- Quantify the loss per deploy. Why does nothing in your dashboards show it?
- List every other way this code loses plays without a deploy.
- Rewrite the contract: when may the gateway answer, and with what?
- Batching was added "for throughput". Where should batching live instead?

**J2. Reconnect burst.** A regional mobile network recovers from an outage. Five million devices reconnect within a minute, each holding about 40 queued plays. Each pod runs a 2 GB heap.
- Compute the arrival rate against normal peak. What happens to the code in J1? What happens if the buffer is replaced with a `ThreadPoolExecutor` using `CallerRunsPolicy`?
- Design admission control and the client's side of the contract (batch size, backoff, jitter).
- How long does the backlog take to drain, and does that matter?

**J3. Partial failure in a batch.** A device uploads 500 plays. Three fail validation (a corrupted track id) and twenty fail to reach Kafka before your deadline.
- What does the response look like? Why is all-or-nothing the worst choice for a device with a permanently bad record in its queue?
- A send that you reported as "retry" actually reached the broker 200 ms after your deadline. What happens next, and why is that acceptable?

**J4. Play identity.** Dedup needs a key.
- Where must the play id be generated and when must it be persisted on the device?
- An engineer proposes generating a UUID in the gateway "to be safe". What breaks?
- Older app versions send no id. Propose a derived key and name its weaknesses.
- Why should the dedup key be scoped by user?

**J5. Position-based edits.** The current playlist API is `insert(trackId, index)`, `remove(index)`, `move(from, to)`, and the service stores the playlist as one ordered array, loading it, mutating it and saving it.
- Give a concrete two-collaborator interleaving in which a user's remove deletes a track they never selected, even with perfect locking.
- Redesign the edits as commands. Show the command types and what each one references instead of an index.
- Where does Strategy fit? List the conflicts that need a policy and your default for each.
- An offline client adds a track and then moves it, before either edit has reached the server. What does that require of item identifiers?

**J6. Applying an operation.** Sketch the transaction that applies one operation.
- How do you serialise concurrent writers on one playlist, and why is that acceptable here when topic 01 argued for optimistic locking on trips?
- How is a retried operation recognised, and what is returned?
- The 10,000-item cap is enforced with a count check. Why is that safe in your design and unsafe in the J5 design without a lock?
- An ORM implementation loads the playlist's items to add one track. What does that cost on a 10,000-item playlist? (Cross-reference topic 09.)

**J7. [Staff] Weeks-old offline edits.** A device comes back after three weeks with 60 queued operations based on a revision 2,000 revisions behind head. Some of the items its operations refer to were removed by others in the meantime.
- What must the server retain to apply these correctly, and for how long?
- What is the storage cost of that retention and how do you bound it?
- What happens to an operation whose reference can no longer be resolved, and what does the user see?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Sources of duplicates.** List every way the same play can reach your pipeline more than once, from the device to the statement. For each, name the layer that removes it. Which of them does an idempotent Kafka producer cover? Which does Kafka exactly-once processing cover?

**K2. "Just dedup in the stream."** A proposal: a Kafka Streams job keeps every play id it has seen in a state store and drops repeats; royalty counts are incremented downstream.
- Size the state store for a 24-hour window and for the 30 days that offline plays require.
- What are the operational consequences of the 30-day version?
- What is wrong with *incrementing* a count, independent of state size?
- Where does streaming dedup still belong?

**K3. Dedup is a merge, not a drop.** Clients report progress: a first report for a play at 20 seconds played (the app was backgrounded), and a final report for the same play id at 3 minutes 10 seconds. They can arrive in either order, or twice.
- Under "first one wins", what is counted in each arrival order?
- Define the merge rule and the three algebraic properties it must have.
- Which fields take which rule?

**K4. Late plays and bucketing.** Raw events land in the lake.
- Do you bucket raw data by event time or by arrival time? What does each choice do to immutability and to reprocessing?
- A play made offline on 28 March arrives on 9 April, and again on 10 April. Design the canonical, deduplicated table so that finding the duplicate does not require scanning 30 days of data.
- Which outputs must be recomputed when it arrives, and how do you make that recomputation idempotent?

**K5. Device clocks.** Device clocks are wrong: minutes off, hours off, or set to 1970.
- A play's device timestamp says 23:59:50 on 31 March; the true time was 00:00:20 on 1 April. Which month owns it? Define the rule so that every retry of the same play gets the same answer.
- How do you correct a device timestamp, and why can the corrected value not be used as part of the dedup or partitioning key?
- What do you do with a timestamp of 1970 or 2099?

**K6. Period close and adjustments.** Design the accounting model.
- States of a period and who may move it.
- How is a closed statement made reproducible to the stream?
- A late play for March arrives in April after March closed. How does it reach a statement, exactly once, without editing March?
- The load job that writes statement lines crashes halfway and is re-run. Show why nothing is double-counted.

**K7. Playlist at the database.** Compare three storage models for playlist order: a single array column, an integer `position` column, and item rows with stable ids and ranks.
- For each, what does "insert at the top of a 10,000-item playlist" write?
- Show the lost update in the array model under `READ COMMITTED`.
- The public API of your product is index-based and carries a snapshot id, and cannot be changed for third parties. How do you serve it on top of an id-based core?

**K8. [Staff] Restatement and audit.** A release changed the qualification rule from "at least 30,000 ms" to "at least 30 s after rounding", so plays of 29.5 seconds counted for three days before anyone noticed. One of those days is in a closed month.
- How do you correct it? What must exist for the correction to be possible at all?
- A rights holder disputes a track's March count. What can you show them?
- Name three invariants you check continuously so that the next such error is caught in hours, not weeks.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Treats plays and playlists as one CRUD service; index-based edits with "last write wins"; "Kafka exactly-once" as the answer to duplicate plays; increments counters from the stream; acknowledges before the broker does |
| Senior | Client-generated ids for plays and items; id-based operations with an idempotent op log; acknowledgment after broker ack with per-event status; dedup as a deterministic merge; correct arithmetic on state size and burst load |
| Staff | All of the above plus: royalty counts recomputed from immutable inputs (replace, never increment); closed periods plus adjustments computed between snapshots; deterministic period attribution under clock skew; tombstone retention reasoning for stale offline edits; loss measured with device sequence gaps; restatement and audit story |
