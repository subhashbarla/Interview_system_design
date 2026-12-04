# 08 — Problem: Card Authorization Switch and Settlement (Card Network / Issuer Processor)

**Self-test sheet. No answers here.** Reference guide: `08-solution-card-authorization-settlement.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** GC pause budgets under a hard latency SLA, off-heap (Netty direct-buffer) leaks, distributed transactions across auth / capture / reversal (2PC versus Saga, stand-in processing, reconciliation), Kafka exactly-once semantics and out-of-order reversal-before-authorization.
**Patterns under test:** Factory, Chain of Responsibility, Strategy.

Not under test here (owned elsewhere): idempotency-key storage and ledger deadlocks (topic 02), outbox mechanics and order-tolerant consumers (topic 01), hot-row locking strategy (topic 03), poison pills (topics 02 and 04).

---

## 1. Business and scale context

### Problem statement

You own the **authorization platform of a large issuer processor**. Card networks hold a small number of long-lived TCP connections to you and send ISO 8583 messages over them. For each authorization request you must answer approve or decline, and if you approve you must place a **hold** against the cardholder's available credit. Days later the network delivers **clearing** files (the merchant's actual presentments); you match them to holds, post them to the account, and settle net positions with the network. In between, things go wrong: acquirers time out and send **reversals**, the network approves on your behalf when you are slow (**stand-in processing**) and tells you afterwards with an **advice**, and messages arrive late, twice, or in the wrong order.

Message types you must handle:

| MTI | Meaning | Can you decline it? |
|---|---|---|
| 0100 / 0110 | Authorization request / response | Yes |
| 0120 / 0130 | Authorization advice (already decided elsewhere, e.g. stand-in) / acknowledgement | No — it already happened |
| 0400 / 0410 | Reversal request / response | No |
| 0420 / 0430 | Reversal advice / acknowledgement | No |
| 0800 / 0810 | Network management (sign-on, sign-off, echo) | — |

Authorization lifecycle on your side:

```
(request) -> APPROVED --clearing--> CLEARED
                 |  \--reversal--> REVERSED
                 |   \--no clearing within N days--> EXPIRED
             DECLINED
(reversal arrives first) -> REVERSED_BEFORE_AUTH
```

### Scale

| Metric | Value |
|---|---|
| Cards on file | 150 million (120 million accounts) |
| Authorizations per day | 80 million (80M / 86,400 = about 926/s average; design peak 6,000/s) |
| Reversals | about 2% of authorizations = 1.6 million/day |
| Stand-in and other advices | about 0.5% = 400,000/day on a normal day; far more during an incident |
| Clearing presentments | about 72 million/day, delivered in batch files several times a day |
| Wire message size | about 400 bytes (ISO 8583, binary bitmap) |
| Authorization row with indexes | about 1.5 KB |
| Authorization storage, 5 years | 80M x 1.5 KB x 365 x 5 = about 219 TB before replication (hot set: 90 days = about 10.8 TB) |
| Lifecycle events to Kafka | about 3 per authorization x 1 KB = about 240 GB/day |
| Network links | 4 networks x 2 data centres x 4 connections = 32 long-lived TCP connections carrying everything |

### Functional requirements

1. Decode and encode ISO 8583 for four networks, each with its own field encodings and twice-yearly specification releases.
2. Decide each authorization through an ordered set of checks: card status, expiry, cryptogram/PIN verification (HSM), velocity limits, risk score, available credit.
3. Place, release, and expire holds. Never approve beyond the credit limit on the online path.
4. Accept reversals and advices unconditionally and converge to the right state whatever order they arrive in.
5. Process clearing files exactly once per record, match presentments to authorizations, post to the ledger, and reconcile against network settlement totals every business day.
6. Publish lifecycle events for the ledger posting pipeline, fraud, and notifications.

### Non-functional requirements

1. **Internal latency: p99 under 100 ms, p99.9 under 250 ms**, measured from the last byte in to the first byte out. Beyond the network's own timer (a few seconds; values vary by network) the network stops waiting and either declines or stands in for you.
2. Availability 99.995% on the authorization path. Kafka, the ledger, and fraud analytics being down must not affect it.
3. No lost holds, no double holds, no double postings.
4. Daily reconciliation breaks (unexplained differences) under 0.001% of volume, each resolved or aged with an owner.
5. PCI DSS: no clear PAN at rest or in any event stream; card tokens only.

---

## 2. Architecture and scale pressure tests

**A1. Latency budget.** You have 100 ms at p99. Break it down stage by stage (decode, lookups, HSM, velocity, risk, hold transaction, encode). Which stages get hard timeouts and what is the fallback for each? Why can you not just add up each stage's p99? What do you answer when the budget is exhausted before the hold, and what must be true if it is exhausted after?

**A2. Thirty-two connections.** All traffic arrives on a few multiplexed, long-lived TCP connections rather than one request per connection. What does that change about load balancing, request/response correlation, backpressure, and deploys? What happens to in-flight requests when one connection drops?

**A3. Sharding.** Choose the shard key for holds and authorizations: `account_id`, card, or the network's transaction identifier. Reversals and clearing records do not carry your internal ids — how are they routed? Where does a uniqueness constraint on the network transaction key have to live for it to mean anything?

**A4. Consistency versus availability, on purpose.** Explain stand-in processing as a deliberate availability-over-consistency decision. Who decides, on what information, and what risk does the issuer accept? Which of your invariants in section 1 does it break, and how is that bounded?

**A5. Single points of failure.** Walk the authorization path and name every component whose failure stops approvals: HSM, velocity store, risk service, database primary, the gateway itself. For each, say whether you fail open, fail closed, or degrade. Then the hard one: the database primary fails over **while your hold transaction's commit is in flight** and the driver throws. What do you answer, and how do you make sure a hold is not left behind?

**A6. Latency versus throughput.** The hold must be durable before you say "approved". Discuss `synchronous_commit` levels and synchronous replicas, group commit, and batching. Which throughput optimisations are off the table under this SLA, and which are free?

**A7. [Staff] Two regions.** The business wants active-active across two regions 60 ms apart. An account's available credit can now be spent in both at once. Lay out the options (synchronous replication, home region per account, splitting the limit) with their latency and risk consequences, and choose.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. G1 tail pauses.** Each authorization pod runs G1 on a 24 GB heap with `-XX:MaxGCPauseMillis=50`. To avoid network lookups, the service keeps 40 million card records in an on-heap `ConcurrentHashMap<String, CardRecord>` (about 12 GB live), refreshed in place by a nightly job and by a change stream during the day. Young pauses are 30–60 ms; a few times an hour a mixed collection pauses for 150–300 ms. Your p99.9 is breached and the network's stand-in rate triples.
- Why does G1 miss a 50 ms goal you set explicitly?
- Why does this particular cache make both young and mixed pauses longer?
- Give fixes at three levels: data structure, process architecture, collector.
- Which logs and metrics prove the pauses are the cause of the latency breach rather than a coincidence?

**J2. Moving to ZGC.** You switch to generational ZGC on Java 21.
- What mechanism makes its pauses independent of heap and live-set size?
- A week later the GC log shows `Allocation Stall` and p99.9 is worse than on G1. Explain what happened and how you size the heap and CPU to prevent it.
- What does ZGC cost compared with G1?
- List four sources of multi-millisecond stalls that no collector choice fixes.

**J3. Allocation discipline.** The decoder turns each message into a `Map<Integer, String>` of data elements, the rule chain builds `BigDecimal` amounts and formatted log lines, and the risk call serialises a JSON document. A profiler shows about 250 KB allocated per authorization.
- At 500 authorizations/s per pod, what is the allocation rate and why does it matter even with a concurrent collector?
- Redesign the hot path. Be specific about what you change and what you leave alone.
- Why is "pool and reuse every object" the wrong conclusion?

**J4. Direct-buffer leak.** Heap usage is flat at 9 GB of 16 GB. Container memory climbs about 150 MB an hour and the pod is OOM-killed (exit code 137) roughly every 14 hours. There is no `java.lang.OutOfMemoryError: Java heap space` anywhere; occasionally a pod logs `io.netty.util.internal.OutOfDirectMemoryError` first. The leak rate tracks the rate of **malformed and duplicate** inbound messages. The handler:

```java
public class AuthInboundHandler extends ChannelInboundHandlerAdapter {
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf frame = (ByteBuf) msg;
        AuthMessage m = codec.decode(frame);              // throws on malformed input
        if (dedupe.seenRecently(m.transactionKey())) {
            return;                                       // retransmission, already answered
        }
        executor.execute(() -> {
            ctx.writeAndFlush(service.authorize(m));
            frame.release();
        });
    }
}
```

- Find every path that leaks. Is there a path that double-releases?
- State the ownership rule for reference-counted buffers in a Netty pipeline. How does `SimpleChannelInboundHandler` differ from `ChannelInboundHandlerAdapter`?
- What changes when you call `slice()`, `retainedSlice()`, or hand the buffer to another thread?
- Rewrite the handler so that ownership is obvious.

**J5. Diagnosing native memory.** You are on call for J4 before anyone has found the bug.
- Why did heap dumps and GC logs show nothing?
- Walk through the tools in order: Netty's leak detector (and its levels), allocator metrics, Native Memory Tracking. What does each tell you and what does each cost?
- Why might `-XX:MaxDirectMemorySize` and the JDK's direct buffer pool metrics not reflect Netty's usage?
- Write the memory budget for a container running a 16 GB heap. What limit do you set and why is `-Xmx` equal to the container limit a guaranteed outage?

**J6. Factory.** Four networks, each with its own bitmap rules, field lengths (fixed, LLVAR, LLLVAR), encodings (ASCII, BCD, EBCDIC), private-use fields, and two specification releases a year that go live per link on a cut-over date.
- Design the parser/encoder creation. What is the factory keyed on, when are products built, and what are their thread-safety requirements?
- How does a new release go live on one link without redeploying or affecting other links?
- What would the non-pattern version of this code look like in three years?

**J7. Chain of Responsibility and Strategy.** Design the authorization decision.
- Show the rule interface and the chain runner. In what order do the rules run, and why is the hold last?
- Risk scoring has a 20 ms budget; the model service sometimes takes 80 ms. Where does Strategy fit, how is a strategy chosen, and what happens on timeout?
- Distinguish Chain of Responsibility from Strategy using this code, not textbook definitions.
- On which thread does the chain run? What happens to a network link if someone runs it on the Netty event loop?

**J8. [Staff] Deploys under a latency SLA.** Every rolling deploy produces a two-minute spike of timeouts and stand-in approvals from the newly started pods, even though they pass health checks.
- Why is a freshly started JVM slow, and for how long?
- Design a deploy procedure for a service fed by long-lived network links that makes this spike disappear.
- What does "ready" mean for this service?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. 2PC versus Saga.** The life of a card payment spans the merchant, acquirer, network, issuer, and several days.
- Model authorization, clearing, reversal, and expiry as a saga. Which step is the reservation, which the confirmation, which the compensations?
- Why is two-phase commit not used between these parties? Give the concrete failure that makes it unacceptable.
- Inside your own company the hold lives in the authorization service and the account ledger lives in core banking. Someone proposes XA across the two databases so "available credit is always exact". Respond.

**K2. Placing the hold.** Two authorizations for the same account arrive 2 ms apart; together they exceed the available credit.
- Write the single SQL statement that makes over-approval impossible, and explain what PostgreSQL does at `READ COMMITTED` when both run concurrently.
- What else must be in the same transaction, and why?
- Why is "read balance, check in Java, then update" wrong even inside a transaction?

**K3. Approved, but the answer never arrived.** You committed the hold and wrote the 0110 approval; the acquirer's timer had already fired.
- What does each party believe? What messages follow, and who is responsible for sending them?
- Three outcomes are possible: a reversal arrives, a stand-in advice arrives, or nothing arrives. How does your state converge in each?
- You hit your own internal deadline *after* the hold committed. Do you answer approve or decline?

**K4. Reversal before authorization.** A 0420 reversal advice arrives for a transaction you have never seen. Forty milliseconds later the original 0100 arrives on a different link.
- How can this happen? Give three mechanisms.
- You may not decline the reversal. What do you store, and what do you answer to the late 0100?
- The harder race: the 0100 is mid-transaction (hold placed, not yet committed) when the reversal arrives. Show that your design cannot leave a hold behind, naming the database mechanism that decides it.
- Reversals are retransmitted until acknowledged, and can be partial. What do duplicates and partials do to your design?
- The same anomaly appears downstream: the ledger consumer sees `AuthorizationReversed` before `AuthorizationApproved`. What do you rely on there?

**K5. Stand-in advices.** Your data centre had a 20-minute brownout. The network approved 600,000 transactions on your behalf and is now delivering them as 0120 advices by store-and-forward: late, in bursts, with duplicates, interleaved with live traffic.
- You cannot decline an advice. What do you do when one takes an account over its limit?
- How do you keep the advice burst from starving live authorizations?
- An advice arrives for a transaction that you *also* approved yourself (your answer was just late). How do you avoid two holds?

**K6. Clearing and reconciliation.** A clearing file has 18 million records.
- The loader crashes at record 4,300,000, and separately the network re-delivers yesterday's file. Design the load so every record takes effect exactly once.
- How do you match a presentment to an authorization? List the reasons amounts and counts legitimately differ.
- What happens to a presentment with no authorization, and to an authorization with no presentment?
- Define the daily reconciliation: which totals are compared between which systems, and what happens to a break?

**K7. Kafka exactly-once.** The ledger posting service consumes `auth.events`, turns each event into two or more double-entry postings, and produces them to `ledger.postings`. Duplicated or half-written posting sets are unacceptable.
- Explain how a Kafka transaction makes "consume, produce N records, commit offsets" atomic. What are `transactional.id`, the producer epoch, and `sendOffsetsToTransaction` each for?
- What is a zombie instance and what stops it?
- What must downstream consumers set, and what do they see if they do not?
- Give the producer, consumer, and broker settings, and the processing loop.

**K8. What exactly-once does not cover.** A design review claims: "We enabled `exactly_once_v2`, so the write to the ledger database is exactly-once too."
- Correct this. List what Kafka transactions do not cover.
- How do you get effectively-once into the ledger database?
- A posting-service instance hangs with a transaction open. Consumers of `ledger.postings` stop making progress on some partitions although new records are being written. Explain (last stable offset) and say what bounds the stall.
- [Staff] Why is none of this on the authorization hot path, and what would it cost if it were?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Treats `MaxGCPauseMillis` as a guarantee; looks for a native leak in a heap dump; proposes 2PC between issuer and acquirer; says "Kafka exactly-once" covers the database; declines a reversal for an unknown transaction |
| Senior | Correct latency budget with per-stage timeouts; explains ByteBuf ownership and fixes the handler; atomic conditional hold; reversal tombstone on a unique transaction key; correct Kafka transaction loop with `read_committed`; resumable, idempotent clearing load |
| Staff | All of the above plus: bounds the risk of stand-in and region failover in money terms; handles the in-doubt commit; designs warm-up and link sign-on as part of readiness; explains what each guarantee does *not* cover (ZGC, EOS, hold expiry) and builds reconciliation as the final safety net rather than an afterthought |
