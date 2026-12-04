# 38 — Problem: Meeting Signalling and the Top-of-Hour Join Storm (Zoom)

**Self-test sheet. No answers here.** Reference guide: `38-solution-meeting-signaling-join-storm.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** the predictable thundering herd at :00 (cold pools, no admission control), roster and meeting-state races, split placement across regions, reminder scheduling when millions of timers fire in the same second.
**Patterns under test:** State (meeting lifecycle), Bulkhead, Token Bucket.
**Owned elsewhere, only cross-referenced here:** JVM warm-up and reactive autoscaling (07), retry budgets and load-shedding theory (24), WebSocket memory and reconnect storms (32), cache stampede basics (06, 16), scheduled-job duplication across pods (25), outbox (01).

---

## 1. Business and scale context

### Problem statement

You own the **signalling plane** of a video meeting product: everything except the audio/video media itself. A participant clicks a link; your system authenticates them, finds the meeting, decides whether they may enter (passcode, waiting room, lock, capacity, "host has not started yet"), decides **which region hosts the meeting**, hands the client a signalling endpoint, and from then on maintains the **roster** (who is in the meeting, who is host, who is muted) and relays control events. You also own **reminders** ("your meeting starts in 10 minutes").

Human calendars are quantised. Most meetings start at :00 or :30, and almost everybody clicks Join within the same few minutes. This is not a surprise spike: it happens 20 or more times every working day, and the calendar told you about it hours in advance.

Lifecycle of one meeting occurrence:

```
SCHEDULED -> WAITING_FOR_HOST -> IN_PROGRESS -> ENDED
                  (guests held or admitted, depending on settings; LOCKED is a flag on IN_PROGRESS)
```

### Scale

| Metric | Value |
|---|---|
| Participant joins per day | 350 million |
| Meetings per day | 40 million (25 million scheduled, 15 million instant or personal-room) |
| Busiest hour | 12% of daily joins = 42 million |
| Joins inside the 5-minute window around :00 of that hour | 50% = 21 million, average 21M / 300 s = 70,000/s |
| Peak second inside the window | about 3x the window average = 200,000 joins/s |
| Mid-hour baseline in the same hour | remaining 21M over 55 min = about 6,400/s (so the peak second is roughly 30x baseline) |
| Peak concurrent participants (open signalling connections) | 30 million |
| Largest meeting | 100,000-participant webinar |
| In-meeting control events (mute, hand, admit, roster changes) | about 1 per participant per 30 s = 1 million/s at peak |
| Scheduled occurrences starting in the single busiest minute | 12% x 25M x 60% = 1.8 million |
| Reminders per day | 25M scheduled meetings x 4 invitees = 100 million |
| Reminders due in the busiest single minute (:50, ten minutes before :00) | 12% x 100M x 60% = about 7 million |
| Meeting metadata, 5 years | 40M x 2 KB x 365 x 5 = about 146 TB before replication |
| Participant session records, 5 years | 350M x 0.5 KB x 365 x 5 = about 320 TB before replication |

### Functional requirements

1. Join by meeting id or link, with passcode, waiting room, lock, join-before-host and capacity rules.
2. A meeting occurrence runs in exactly one region at a time; all participants, wherever they are, land in the same instance.
3. Maintain a roster with exactly one host; relay control events to all participants in a consistent order.
4. Reconnects (network change, gateway restart) restore the same participant, not a duplicate.
5. Reminders by push and email at a configurable offset before the start; no reminder for a cancelled or moved meeting; no duplicates.

### Non-functional requirements

1. Join latency (click to "in the meeting", signalling only) p99 under 2 s, including at :00.
2. Signalling availability 99.99%. **A running meeting must never be degraded by other people joining other meetings.**
3. Capacity and host uniqueness are hard invariants; the roster view may lag by up to 1 s.
4. Reminders delivered within 60 s of the target time.
5. Losing one region must not prevent meetings from starting elsewhere.

---

## 2. Architecture and scale pressure tests

**A1. A herd you can see coming.** How is this spike different from an unplanned flash crowd (topic 07)? List exactly what you know in advance, how far in advance, and what work you can therefore move out of the :00 minute. Would you autoscale for it? Defend the answer with the numbers above.

**A2. Dependency budget of a join.** Write down every system a naive join touches between the click and "in the meeting". Then redesign the path so that the work done in the peak second is as close to "one TLS handshake and one in-memory-store call" as you can make it. What still cannot be precomputed?

**A3. Admission control.** At 200,000 joins/s you have capacity for 150,000. Where do you put the limit (client, edge, service), what does a limited user see, and in what order do you serve: new guests, hosts, reconnecting participants of running meetings, in-meeting control operations, pre-join requests? Why is a plain 503 the worst possible answer here?

**A4. One meeting, one region.** Two invitees, one in Frankfurt and one in Singapore, click Join for a not-yet-started meeting in the same 10 ms. Each hits their nearest region. How do you guarantee they end up in the same meeting instance and not in two half-meetings? Why does "write the placement to a multi-region, last-writer-wins table" not work?

**A5. Single points of failure.** Walk the join path and the in-meeting path. For each component, state the blast radius of losing it. Pay particular attention to the store holding live rosters: if a shard of it fails over and loses its last second of writes, what is wrong afterwards and who repairs it?

**A6. Consistency versus availability.** Classify: capacity limit, host role, waiting-room admission, lock flag, the roster as displayed to participants, attendance reports, reminders. For each, what is the cost of being briefly wrong, and which side of the trade do you choose during a partition between regions?

**A7. [Staff] Region loss at 09:58.** One of three regions serving a continent fails two minutes before the biggest herd of the day. It hosted a third of the running meetings, and it was the designated home for a third of the meetings about to start. Describe the next ten minutes: capacity arithmetic, what happens to running meetings, what happens to pre-decided placements, what you turn off, and when you fail back.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Cold pools at :00.** Each join-service pod: HikariCP `maximumPoolSize=100`, `minimumIdle=5`, `connectionTimeout=1000`. Between :35 and :58 traffic is light and the pool shrinks to 5 connections. At :00:00 the pod starts receiving 2,000 joins/s (200,000/s over 100 pods), each holding a connection for about 25 ms. The database is healthy and nearly idle, yet for the first several seconds a large fraction of joins fail with a connection timeout, and then everything recovers on its own.
- Explain why, with arithmetic, given that a new TLS database connection takes about 40 ms to establish.
- The same pattern hits the pod's outbound HTTP client and its Redis connections. Why were those cold too?
- What does the database see, summed over 100 pods?
- Give the configuration and the readiness rule that make :00 uneventful.

**J2. Token bucket.** A teammate wrote:

```java
@Component
public class JoinLimiter {
    private int tokens = 5000;

    @Scheduled(fixedRate = 1000)
    public synchronized void refill() { tokens = 5000; }

    public synchronized boolean tryAcquire() {
        if (tokens > 0) { tokens--; return true; }
        return false;
    }
}
```

- List the defects: correctness, burst shape, contention, and what happens to the limit when the deployment scales from 40 to 100 pods.
- Write a lock-free token bucket that refills continuously.
- Per-pod bucket or one global bucket in Redis? Where does the number 5,000 come from, and what would you use instead of a fixed number?

**J3. Bulkheads.** The join service also serves in-meeting control calls (mute all, admit from waiting room, end meeting), "list my upcoming meetings", and the reminder service's callbacks. All share one Tomcat pool of 200 threads. At :00 a host of an already-running board meeting cannot admit a late attendee: the request times out.
- Explain the failure and design the bulkheads: which classes of work, semaphore or thread-pool isolation, what sizes, and what each does when full.
- The service moves to virtual threads. What changes about bulkheading and what does not?

**J4. State pattern with shared state.** Join behaviour depends on the meeting's lifecycle state and settings: before the host arrives guests wait (or start the meeting, if join-before-host is on); with a waiting room they queue for admission; a locked meeting rejects; an ended one rejects.
- Model this with the State pattern. Show the interface and one state.
- The state lives in a shared store and thousands of joins race in the same second. If the State object decides in the JVM from a snapshot, the decision can be stale by the time it is applied. Where do you draw the line between "decided in Java" and "enforced atomically in the store"? Why not compare-and-set on a version, as in topic 01?

**J5. Roster races.** Production code for joining a webinar capped at 1,000:

```java
public JoinResult attach(long meetingId, Participant p) {
    Long size = redis.opsForHash().size(rosterKey(meetingId));
    if (size >= capacity(meetingId)) return JoinResult.full();
    redis.opsForHash().put(rosterKey(meetingId), p.id(), p.json());
    if (size == 0) redis.opsForHash().put(metaKey(meetingId), "hostPid", p.id());
    return JoinResult.joined();
}

private int capacity(long meetingId) {
    return capacityCache.computeIfAbsent(meetingId, id -> meetingClient.fetchSettings(id).capacity());
}
```

`capacityCache` is a `ConcurrentHashMap`. After a popular webinar, the attendance report shows 1,043 attendees and the recording shows two people with host controls.
- Identify every race.
- Fix it. What is the unit of atomicity and where does it run?
- What is wrong with the `computeIfAbsent` line under a herd, and why is it worse on virtual threads with JDK 21?

**J6. Timers in the JVM.** The first reminder implementation scheduled one task per reminder on a `ScheduledThreadPoolExecutor` when the meeting was created.
- Estimate the heap for 100 million pending reminders.
- What happens on a deploy at 09:49? On a meeting being rescheduled?
- Someone replaces it with `@Scheduled(cron = "0 * * * * *")` on every pod, selecting due reminders from the database. Now users get 40 copies. Topic 25 covers the distributed-lock fix; explain why a single lock holder is still the wrong shape for 7 million reminders due in one minute.

**J7. [Staff] Deploys and capacity around the hour.** A routine rolling deploy of the join service started at 09:56 and "caused" an incident at 10:00 although the new version was fine. Separately, the signalling gateways hold 30 million long-lived connections.
- Explain the join-service incident and write the deploy policy.
- How do you deploy gateways without creating your own reconnect storm?
- Would you run scheduled scaling, reactive autoscaling, or static capacity for each tier? (Warm-up mechanics are in topic 07; answer at the policy level.)

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Live meeting state.** Design the data model for live state (meeting meta, roster, waiting room) in an in-memory store.
- Keys, and how you guarantee that one meeting's keys can be updated atomically in a clustered deployment.
- Show the atomic join operation: capacity, lock, host assignment, reconnect replacing an older connection, and a per-meeting sequence number.
- Why not PostgreSQL for this? What durability do you actually have, and why is that acceptable?

**K2. Ghosts and duplicates.** A gateway node holding 100,000 connections is killed. Its participants remain in rosters forever ("ghosts"). Separately, a user whose Wi-Fi flaps appears twice in the roster.
- Design liveness so that ghosts are removed within about 20 s without 30 million per-participant heartbeat writes.
- Design reconnect identity so that a flap replaces the entry instead of duplicating it, and a stale "leave" from the old connection cannot remove the new one.
- After a store failover loses a second of roster writes, how does the roster heal?

**K3. Meeting lookup at :00.** Meeting metadata lives in PostgreSQL, sharded by `meeting_id`.
- 1.8 million occurrences start in the same minute. How do you make sure none of their lookups hit the database in that minute? Give the query the pre-warmer runs and the exact index that serves it.
- What about meetings you cannot predict (instant meetings, personal rooms)?
- A host edits the meeting (new passcode) at 09:59. How does the edit reach the cache and already-issued join credentials?

**K4. Placement as a compare-and-set.** Implement "exactly one home region per occurrence".
- Where does the authoritative record live, and what is the exact write that decides the winner?
- How do other regions learn the answer cheaply?
- How do you move a meeting's home (region failure) without two regions both believing they host it? What carries the fencing token, and where is it checked?

**K5. Seven million reminders in one minute.** Design the durable reminder scheduler.
- Schema and the claim query that lets many dispatchers work one minute's reminders in parallel without double-sending.
- Kafka has no delayed delivery. How do you get "send at 09:50:00, give or take" out of it?
- A meeting is cancelled at 09:49:30, after its reminder was already claimed. A dispatcher dies mid-bucket. Show that neither produces a wrong or duplicate reminder.
- [Staff] What is the cheapest way to make most of this load disappear?

**K6. Signalling event order.** Participants occasionally see "Asha left" followed by "Asha joined" for someone who is in the meeting, or a mute icon stuck in the wrong state.
- Give three ways control events for one meeting get reordered or lost between the store and the clients.
- Design the ordering scheme: who assigns the sequence, what the client does on a gap, and which transport carries live events versus the durable record.
- What changes for a 100,000-participant webinar?

**K7. [Staff] The event log behind the meeting.** Joins, leaves and lifecycle changes are also written to Kafka for attendance reports, billing, and to trigger cloud-recording and transcription workers when a meeting starts.
- Size the topic for the peak and decide what the consumers are sized for. Is lag at :00 a problem?
- Recording start must not wait behind 20 million attendance events. Kafka has no message priorities — what do you do?
- The live path must not depend on Kafka. Show where the dependency is cut and what is lost if Kafka is down for ten minutes at 10:00.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Treats :00 as an autoscaling problem; puts a rate limiter in front and stops; roster as check-then-add; reminders as a cron job; "use a global database" for placement |
| Senior | Quantifies the herd; fixed-size pre-warmed pools with readiness gating; correct token bucket and priority classes; atomic join in the store with sequence numbers; gateway leases for ghosts; bucketed, claimable reminder schedule with idempotent sends |
| Staff | Moves work off the peak (pre-issued credentials, pre-decided placement, pre-warmed state, on-device reminders); protects running meetings above all with bulkheads and priority; fenced placement epochs and a credible region-loss plan; treats connections as the source of truth and the store as a rebuildable view; deploy and capacity policy built around the clock |
