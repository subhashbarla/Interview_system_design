# 25 — Problem: Neighbourhood Feed and Digest Notifications (Nextdoor)

**Self-test sheet. No answers here.** Reference guide: `25-solution-neighborhood-feed-notifications.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** scheduled-job duplication across pods, batch chunk transactions and restartability (including long-transaction damage), geo-scoped feed queries, notification dedup and rate limiting (with poison notifications).
**Patterns under test:** Template Method (batch steps and digest variants), Strategy (channel selection).

---

## 1. Business and scale context

### Problem statement

You own two systems for a neighbourhood social network:

1. **Feed Service.** A member sees posts from their own neighbourhood and from a fixed set of nearby neighbourhoods. Posts are scoped by geography, not by a follow graph.
2. **Notification Platform.** Real-time pushes (new post, reply, urgent alert) and a **daily digest email** sent at 07:00 in each member's local time, built by a scheduled batch job.

Address verification, moderation, and ranking models belong to other teams.

### Scale

| Metric | Value |
|---|---|
| Verified members | 100 million |
| Daily active members | 20 million |
| Neighbourhoods | 340,000 (average about 300 members; large ones 5,000) |
| Nearby set per neighbourhood | about 15 neighbourhoods |
| New posts per day | 5 million (average 58/s, peak 400/s) |
| Comments per day | 20 million |
| Feed reads | 20M x 8 = 160 million/day (average 1,850/s, peak 8,000/s) |
| Digest subscribers | 60 million; the largest time-zone slice (US Eastern) is 15 million |
| Digest send rate, largest slice | 15M / 3,600 s = about 4,200 emails/s if sent within one hour |
| Real-time notifications | 300 million/day (average 3,500/s, peak 20,000/s) |
| Urgent alert fan-out | one post to own plus nearby neighbourhoods: up to about 5,000 recipients |
| Post storage, 5 years | 5M x 2 KB x 365 x 5 = about 18 TB |
| Notification log | 360M/day x 300 B = about 108 GB/day; 30-day retention = about 3.2 TB |

### Functional requirements

1. Feed: newest posts visible to the member's neighbourhood (own plus nearby), paginated.
2. Real-time notifications for posts, replies, and urgent alerts, respecting per-member preferences and quiet hours.
3. Daily digest email at 07:00 local time: top posts from the last 24 hours, excluding removed posts and muted authors.
4. A member receives a given notification at most once per channel, and no more than a configured number of non-urgent pushes per day.
5. Channel choice depends on notification type, member preferences, and device state.

### Non-functional requirements

1. Feed p99 under 200 ms.
2. Urgent alerts delivered to 95% of recipients within 30 seconds, even during the digest hour.
3. Digest: every subscriber gets exactly one email per day, 95% within 60 minutes of 07:00 local.
4. A batch failure must be resumable without re-sending to members already handled.
5. Batch work must not degrade the feed's database.

---

## 2. Architecture and scale pressure tests

**A1. Feed model.** Fan-out on write to each member's timeline, or pull at read time? What is the natural fan-out unit in this product, and how does that change the cost compared with a follow-graph feed? Estimate the size of your cache.

**A2. Geography.** How does a member end up in a neighbourhood, and how is "nearby" determined? Where in the request lifecycle does geometry get evaluated? What happens to feeds, caches, and digests when a neighbourhood boundary is redrawn or a large neighbourhood is split in two?

**A3. Partitioning the post store.** Compare partitioning by geographic region against hashing by neighbourhood id. Which queries stay single-shard under each? How do you handle a neighbourhood whose nearby set lives on another shard?

**A4. Hot region.** A wildfire hits one metro area: posts there rise 50x for six hours, almost all marked urgent, and every member in 2,000 neighbourhoods is refreshing the feed. Walk through what happens to the feed store, the cache, and the notification pipeline. What is the first thing members complain about?

**A5. Single points of failure.** Walk the digest path from "it is 07:00 in New York" to "email delivered". Name each component whose failure causes no digest, a late digest, or a duplicate digest, and the mitigation.

**A6. Delivery guarantees by notification class.** At-least-once or at-most-once? Answer separately for an urgent safety alert, a "someone replied" push, and the digest email, and justify each in terms of the cost of a duplicate versus a miss.

**A7. [Staff] Send-time shaping.** Product wants all 15 million Eastern digests to land at exactly 07:00. Explain every downstream consequence (email provider limits, sender reputation, the click-through traffic wave on the feed, content staleness between build and send) and propose what you would actually commit to.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Scheduled job on every pod.** Production code in the notification service, which runs 40 pods:

```java
@Scheduled(cron = "0 0 * * * *")
public void sendDigests() {
    List<String> zones = zoneCalculator.zonesAtLocalHour(7);
    digestService.buildAndSendFor(zones);
}
```

On launch day some members receive dozens of identical digest emails.
- Explain exactly why.
- Give three different ways to ensure a single execution and the weakness of each.
- Why is a distributed lock alone not a sufficient answer for "exactly one digest per member"?

**J2. Lock tuning.** The team adds ShedLock:

```java
@Scheduled(cron = "0 */15 * * * *")
@SchedulerLock(name = "digest", lockAtMostFor = "PT5M")
public void sendDigests() { ... }   // runs the whole digest build synchronously
```

The Eastern slice takes 50 minutes. Members in that slice get three or four emails.
- Explain the timeline.
- What are `lockAtMostFor` and `lockAtLeastFor` each for? What goes wrong if the pods' clocks disagree, and how do you avoid depending on them?
- A pod holding the lock stalls for 6 minutes (stop-the-world pause or CPU throttling) and then continues. What has happened in the meantime, and what does that tell you about locks with expiry?
- Redesign so the scheduled method is safe to run on two pods at once.

**J3. One giant transaction.** The first batch implementation:

```java
@Transactional
public void buildAndSendFor(List<String> zones) {
    List<Member> members = memberRepo.findDigestSubscribers(zones);   // 15 million rows
    for (Member m : members) {
        Digest d = digestBuilder.build(m);
        emailClient.send(d);                 // HTTP call to the email provider
        m.setLastDigestDate(today);
    }
}
```

- List everything wrong with it: memory, transaction duration, connection use, failure behaviour.
- Redesign as a chunk-oriented Spring Batch step. What is inside each chunk's transaction and what must be outside it?
- How do you pick the chunk size? Give the trade-off at 50, 500, and 50,000.

**J4. Restart after a crash.** The worker pod is OOM-killed when the Eastern slice is 60% complete.
- What state does Spring Batch have, and what does it not know?
- You try to restart the job and it refuses. Why, and how do you recover?
- Which members are at risk of two digests, and which of none? What makes the restart safe?
- The step is fault-tolerant with a skip policy. What does Spring Batch do when the writer throws on one item in a chunk of 500, and what does that require of your processor?

**J5. The paging reader that skips rows.** The reader is a `JpaPagingItemReader` with page size 500 over:

```sql
SELECT m FROM Member m WHERE m.digestEnabled = true AND m.tz = :tz AND m.lastDigestDate < :today ORDER BY m.id
```

The writer sets `lastDigestDate = today`. The job reports success, but roughly half the slice never gets a digest.
- Explain precisely why.
- Give two fixes. Which reader would you use, and what is its paging technique?
- Separately from correctness, what is the cost profile of offset paging across 15 million rows?

**J6. Pattern selection.** There are now three digest variants (daily, weekly, "urgent recap") sharing most steps, and channel choice is a growing `if/else` on notification type, preferences, and device state.
- Apply Template Method to the digest variants. Show the skeleton and which steps are hooks.
- Apply Strategy to channel selection. Show the interface and how a strategy is chosen.
- When does Template Method become a liability, and what do you move to instead?

**J7. [Staff] Sizing the batch.** Building one digest costs about 3 ms of CPU plus a content lookup. The Eastern slice is 15 million members and must be built within a two-hour lead window.
- How many threads or partitions do you need? Show the arithmetic.
- `JdbcPagingItemReader` is shared by 16 threads and members are skipped or duplicated. Why? Give two correct ways to parallelise.
- How many database connections does one worker thread need at once, and what does that mean for HikariCP sizing?
- What single optimisation cuts the cost per member by an order of magnitude in this particular product?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The feed query.**

```sql
SELECT * FROM post
WHERE neighbourhood_id = ANY(:visibleIds)      -- 16 ids
ORDER BY created_at DESC
LIMIT 20;
```

with an index on `(neighbourhood_id, created_at DESC)`. It is fast in staging and takes seconds in production for some members.
- Explain the two plans the database can choose and when each is slow.
- Give three ways to fix it and choose one.
- Write the pagination predicate for page 2 and explain why `OFFSET` is wrong here.

**K2. Long-transaction damage.** The digest reader used a JDBC cursor over the member table on the primary, open for three hours. The next morning, feed queries are slower, several tables have doubled in size, and autovacuum has been running all night without effect.
- Explain the mechanism.
- The team moves the reader to a read replica. The job now fails intermittently with "canceling statement due to conflict with recovery". Why? What does `hot_standby_feedback` change, and what does it cost?
- What is the correct read pattern, and which settings and metrics guard against a recurrence?

**K3. Retention cleanup.** A nightly job runs `DELETE FROM notification_log WHERE created_at < now() - interval '30 days'` — about 360 million rows each night.
- What does this do to the WAL, replicas, vacuum, and concurrent queries?
- Give the design that makes retention a metadata operation, and the fallback if you cannot repartition the table.

**K4. Duplicate notifications.** Members report getting the same push two or three times, and sometimes a push plus an identical line in the digest.
- List at least five independent causes of a duplicate in this pipeline.
- Design the dedup key and the store. What is the dedup window?
- "Reserve then send" or "send then record"? Explain what each loses on a crash and choose per notification class.
- What do the push providers offer that makes a duplicate harmless on the device?

**K5. Rate limits.** Two limits apply: a member gets at most 8 non-urgent pushes per day, and the email provider accepts at most 5,000 messages per second.
- Where do you enforce each, with what data structure?
- Two consumer threads process notifications for the same member concurrently and the member gets 9. Fix it two ways.
- What happens to a notification that exceeds the member's cap?
- How do you hold a Kafka consumer to 5,000/s without getting it evicted from the group? What do you do when the provider starts returning throttling errors?

**K6. Poison notifications.** One notification references a post whose author was deleted; the template throws a `NullPointerException` every time. Elsewhere, 3% of push sends fail because the device token is no longer registered.
- Classify the failures you expect and say what happens to each class.
- What is wrong with retrying everything ten times?
- A digest built at 05:00 includes a post that moderation removed at 06:00. It is sent at 07:00. How do you prevent that?
- How does a poison item behave inside a Spring Batch chunk, as opposed to inside a Kafka consumer?

**K7. Priority and fan-out.** At 07:05 Eastern, 15 million digest sends are in flight. An urgent alert is posted in a 5,000-member area.
- What must be true of your topic and consumer layout for the alert to meet its 30-second target?
- How do you expand one post into 5,000 notifications without one long-running consumer callback?
- [Staff] During the wildfire in A4, a member would receive 60 urgent pushes in an hour. What do you do, given that these are the notifications you promised never to suppress?

**K8. [Staff] Exactly one digest per member per day.** Walk the whole chain — scheduler, job launch, chunk, send request, queue claim, sender, email provider — and for each hop state the mechanism that prevents a duplicate and the mechanism that prevents a loss. Where is a duplicate or a miss still possible, and which do you choose to accept?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Add a distributed lock" as the whole answer to duplication; one transaction around the batch; `OFFSET` paging; fans out feeds per member; retries every failed notification |
| Senior | Explains lock expiry and layers a job-instance guard plus a per-member unique key; chunked, restartable step with remote calls outside the transaction; diagnoses the paging-reader skip; keyset feed query with the right index; dedup key plus per-member rate limit; classifies permanent versus transient failures |
| Staff | All of the above plus: explains MVCC horizon and replica-conflict consequences of long reads; isolates urgent traffic from bulk; chooses delivery guarantees per notification class and says what is knowingly accepted; shapes send time around provider limits and the click-through wave; handles boundary redraws and crisis-volume bundling |
