# 15 — Problem: Auction Bidding with Last-Second Sniping (eBay)

**Self-test sheet. No answers here.** Reference guide: `15-solution-auction-bidding.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** hot-row contention on a sniped auction (optimistic retry thrash, lock queues eating the pool), auction-close timing (timers, clock skew, check-then-act across the deadline), bid ordering and tie-breaks, out-of-order bid events and an exactly-once close.
**Patterns under test:** State (auction lifecycle), Strategy (proxy bidding and increments).
**Owned elsewhere, cross-referenced only:** outbox and order-tolerant consumers (01), idempotency keys (02), pool/lock timeout hierarchy (03), isolation levels in depth (05), GC pause budgets (08).

---

## 1. Business and scale context

### Problem statement

You own the **Bidding Service** for timed auctions. Sellers list an item with a start price, an optional hidden reserve, and a fixed end time. Buyers place **proxy bids**: a bidder submits the maximum they are willing to pay, and the system bids on their behalf the minimum needed to stay ahead, one increment above the second-highest maximum. The auction has a **hard close**: no extension. Experienced buyers therefore "snipe" — they submit their real maximum in the final seconds, often through automation, so a popular auction receives most of its bids in its last ten seconds.

Lifecycle:

```
SCHEDULED -> LIVE -> ENDED_SOLD      (high bid exists and reserve met)
                \--> ENDED_UNSOLD    (no bids, or reserve not met)
                \--> CANCELLED       (seller ends early; only under policy rules)
```

When an auction ends as sold, exactly one order must be created for the winner.

### Scale

| Metric | Value |
|---|---|
| Live auctions at any moment | 20 million |
| Auctions closing per day | 3 million (average 35/s; peak 300/s; sellers favour round times such as Sunday 21:00:00, when up to 50,000 close in the same second) |
| Bid attempts per day | 30 million (average 350/s, peak 3,000/s) |
| Hot auction, typical | 500 bid attempts in the final 10 s (50/s on one row) |
| Hot auction, extreme | 2,000 bid attempts in the final 5 s (400/s on one row) |
| Item-page reads showing current price | peak 50,000/s |
| Bid row | about 200 bytes |
| Auction row | about 1 KB |
| Event payload | about 1 KB |
| Bid storage, 5 years | 30M x 200 B x 365 x 5 = about 11 TB before replication |
| Auction storage, 5 years | 3M x 1 KB x 365 x 5 = about 5.5 TB before replication |
| Event storage, 5 years | about 40M events/day x 1 KB x 365 x 5 = about 73 TB before replication |

### Functional requirements

1. Place a proxy bid; respond synchronously with: accepted and leading, accepted but outbid, too low, or auction ended.
2. Enforce increments by price band, the reserve, and "earlier maximum wins a tie".
3. Close each auction at its end time; determine the winner and final price; emit one close event.
4. Notify bidders when they are outbid; show a current price and bid count on the item page.
5. Retried bid requests (mobile, sniping tools) must not create two bids.

### Non-functional requirements

1. Bid latency p99 under 200 ms, **including during the final seconds of a hot auction**.
2. A bid acknowledged as accepted is never lost; a bid that arrived after the end is never accepted.
3. All pods agree on one total order of bids per auction and one definition of "before the end".
4. Close materialised within 1 second of the end time; the close event is produced exactly once per auction.
5. A hot auction must not degrade bidding on the other 20 million.

---

## 2. Architecture and scale pressure tests

**A1. Sharding and data placement.** Choose the shard key for auctions and bids. Where do bids live relative to their auction, and why does that matter for the bid transaction? How do you serve "my bids" and "items I am watching" for a buyer?

**A2. The authority for time and order.** Eighty stateless pods, each with its own clock, accept bids for the same auction. Define precisely, as a mechanism and not as a wish: (a) what makes bid X "earlier" than bid Y, and (b) what makes a bid "before the end". A bid request reached your load balancer 40 ms before the end and was processed 30 ms after it. Accepted or not? Defend the policy.

**A3. The hot auction.** Take the extreme case: 400 bid attempts/s on one auction for 5 seconds. Estimate the serial capacity of one auction row with numbers (round trips, commit time). What happens when demand exceeds it, and to whom? List the layers of protection you would add, cheapest first.

**A4. Read path.** 50,000 reads/s of current price, some of them on auctions whose price changes 50 times a second. What do you cache, how is it updated, and what anomalies can a buyer see? There is a property of auction prices that makes a stale cache safe to use as a write-path pre-filter — what is it, and what exactly can you reject without touching the database?

**A5. Single points of failure.** Walk the bid path and the close path. For each component, say what stops when it fails. What happens to auctions that reach their end time while the component responsible for closing them is down?

**A6. Trade-offs.** (a) Consistency versus availability: a shard primary is unreachable during an auction's final 30 seconds. What does the system do, and what does the business do afterwards? (b) Latency versus throughput: your design serialises writes per auction. What is the ceiling, and which knob trades latency for a higher ceiling?

**A7. [Staff] Two alternative designs.** (a) Replace the database row lock with a log-sequenced single writer: bids are appended to a partition keyed by auction and applied in log order. What gets better, what gets worse, and at what bid rate would you switch? (b) Product wants a soft close: any bid in the final two minutes extends the auction by two minutes. Which parts of your design change and which do not?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The in-JVM lock.** An engineer fixed a "two winners" bug like this:

```java
private final ConcurrentHashMap<Long, Object> locks = new ConcurrentHashMap<>();

public BidResult placeBid(PlaceBid cmd) {
    synchronized (locks.computeIfAbsent(cmd.auctionId(), id -> new Object())) {
        Auction a = auctionRepo.findById(cmd.auctionId()).orElseThrow();
        if (cmd.maxMinor() > a.getCurrentPriceMinor()) {
            a.acceptBid(cmd);
            auctionRepo.save(a);
        }
        return BidResult.of(a);
    }
}
```

- The bug still reproduces in production. Why?
- Name two further problems this code creates under load and over time.
- Is there any legitimate role for an in-process, per-auction concurrency primitive in the final design? What would it be and what would it not guarantee?

**J2. Optimistic retry thrash.** The next attempt uses `@Version` on the auction and `@Retryable(maxAttempts = 5)` around the transaction. It works in testing. On a hot auction, 50 bids arrive within the same 100 ms.
- How many transactions run in total if retries were unlimited? With five attempts, roughly how many of the 50 bids fail with a conflict error, and why is that failure especially bad in this product?
- On PostgreSQL, do the losing transactions at least fail fast? Describe what a losing `UPDATE ... WHERE version = ?` actually does.
- State the rule of thumb for choosing optimistic versus pessimistic locking, and apply it to trips (topic 01) versus this auction.

**J3. Lock queue eats the pool.** You switch to `SELECT ... FOR UPDATE`. Pods have HikariCP `maximumPoolSize=12`. At Sunday 21:00:00 several hot auctions end together. For about ten seconds, bids on *unrelated, quiet* auctions time out with `Connection is not available`.
- Explain with arithmetic, starting from arrival rate versus service rate on one row.
- What bounds the damage inside the pod, and what bounds it at the database?
- A bidder's request is rejected by your protection at T minus 1 second. What do you return, and what can the client do with it?

**J4. Scheduling the close.** The first implementation:

```java
public void onAuctionCreated(Auction a) {
    scheduler.schedule(() -> closeAuction(a.getId()),
            Duration.between(Instant.now(), a.getEndsAt()).toMillis(), TimeUnit.MILLISECONDS);
}
```

where `scheduler` is a `ScheduledThreadPoolExecutor` with 4 threads.
- List every way this fails: deploys, pod count, memory with 20 million live auctions, and a seven-day delay.
- What is a hashed timer wheel, what are its complexity and precision properties compared with the executor's delay queue, and what must never happen on its worker thread?
- Design the close mechanism so that correctness does not depend on any timer firing on time, or at all.

**J5. Clocks and check-then-act.** The bid path contains:

```java
if (Instant.now().isAfter(auction.getEndsAt())) return BidResult.ended();
// ... compute proxy outcome ...
auctionRepo.save(auction);
```

- Give three distinct ways this accepts a bid after the end or rejects one before it.
- Where must the time check live, and against which clock? There is a subtle trap in *where in the SQL* you read the database clock — what is it?
- When is `System.nanoTime()` the right clock and when is it the wrong one?

**J6. Pattern selection.** Auction formats are multiplying: classic proxy auction, auction with Buy It Now (available until the first bid or until the reserve is met), and multi-quantity auctions. Increments differ by price band and by marketplace country.
- Use State for the lifecycle and Strategy for bid evaluation. Show the interfaces and the proxy strategy.
- A `PlaceBid` arrives for an ended auction; a retried `PlaceBid` arrives for a bid that was already accepted. How is each answered, and why are they different from the "late command is a no-op" rule in topic 01?

**J7. [Staff] The last second.** A buyer submits at T minus 800 ms. The pod handling it is 40 seconds old, or takes a 600 ms GC pause. The bid is rejected as late and the buyer loses an item they would have won.
- Is this a bug? What do you promise users, and what SLO expresses it?
- What do you build so that tail latency in the closing second is bounded, and what do you do with a request that you already know will be late?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The bid transaction.** Write the bid transaction statement by statement. Which isolation level does it need and why? What exactly does the row lock protect? Why is this not a case for `SERIALIZABLE`? What do 500 updates in ten seconds do to that one row physically in PostgreSQL, and which table setting helps?

**K2. Ordering and tie-breaks.** Two bidders submit the same maximum. Their requests hit different pods within the same millisecond. Who wins, what is stored that proves it later in a dispute, and why is ordering by a timestamp column wrong even with perfectly synchronised clocks?

**K3. Proxy-bidding correctness.** Start price 100, flat increment 5, no reserve. Compute the leader and the displayed price after each step:
1. A bids max 200.
2. B bids max 150.
3. D bids max 203.
4. C bids max 203.
5. A bids max 250.
6. E bids max 250.
7. A raises their own max to 300.

Then: with a reserve of 260, what is the price after step 7? Which steps are the ones a naive implementation gets wrong?

**K4. Closing exactly once.** Two pods attempt to close the same auction while a bid transaction for it is in flight. Write the close so that: the auction is closed once, the in-flight bid is either fully counted or cleanly rejected, and the close event exists if and only if the close committed. What does the bid transaction see in each interleaving?

**K5. The close sweeper.** Write the query that finds auctions due for closing and the index behind it. How do several sweeper instances avoid double work without leader election? 50,000 auctions end in the same second: show that you meet the 1-second requirement, or say what you relax. What happens to an auction whose row is locked by a bid when the sweeper passes?

**K6. Out-of-order bid events.** Events are keyed by `auction_id`. Still:
- A bidder receives "You're the highest bidder" three seconds after "You've been outbid", and the earlier message is the true one.
- The cached price on the item page goes *down*.
- A consumer receives `AuctionClosed` and afterwards a `BidAccepted` for the same auction.

For each: how did it happen (cite the general causes from topic 01 rather than relisting them), what must the event carry, and what does the consumer do? What extra rule do outbid notifications need in the final minute?

**K7. Exactly-once close downstream.** The order service consumes `AuctionClosed` and creates the order and the payment request. The event is delivered twice, and once more a day later after a consumer-group offset reset. Show the mechanism that yields one order. Would Kafka transactions solve this? One sentence, with the cross-reference.

**K8. [Staff] Failover at the closing second.** The shard primary dies two seconds before a high-value auction ends. Failover takes 20 seconds.
- Which bids can be lost, depending on the replication mode? What does the buyer who saw "You're winning" experience?
- The new primary comes up. The sweeper is still running. What does it do to every auction that "ended" during the outage, and why is that wrong?
- What do you build: replication settings, a gate on the sweeper, and a business policy? What must happen to clients' countdowns?
- The new primary's clock is 150 ms behind the old one. Consequences?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Uses `synchronized` or application clocks for correctness; orders bids by timestamp; "use optimistic locking with retries" on a hot row; closes auctions from an in-memory timer; cannot compute step 3 or 6 of K3 |
| Senior | Row lock with a per-auction sequence as the order; time gate evaluated against the database clock inside the locked transaction; correct retry-thrash and lock-queue arithmetic; idempotent conditional close with outbox; sweeper with partial index and `SKIP LOCKED`; version-guarded consumers |
| Staff | All of the above plus: monotonic-price pre-filter and per-auction admission control with honest client semantics; timers treated as a latency optimisation only; failover policy (synchronous replication, sweeper gate, auction extension); can argue row lock versus log sequencer with numbers; shows how soft close changes nothing fundamental because no timer is authoritative |
