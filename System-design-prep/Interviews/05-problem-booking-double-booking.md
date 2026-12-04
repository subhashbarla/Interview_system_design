# 05 — Problem: Booking Without Double-Booking (Airbnb)

**Self-test sheet. No answers here.** Reference guide: `05-solution-booking-double-booking.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** isolation anomalies that allow double-booking (check-then-insert, write skew, phantoms), long transactions held open around payment, retry of serialization failures (SQLSTATE 40001), out-of-order calendar sync events.
**Patterns under test:** State (booking lifecycle), Saga (hold, pay, confirm, with hold expiry).
**Owned elsewhere, only cross-referenced here:** outbox and consumer idempotency (topic 01), idempotent payment calls and unknown outcomes (topic 02), HikariCP sizing (topics 01 and 03).

---

## 1. Business and scale context

### Problem statement

You own the **Reservation Service**: the system of record for which nights of which listing are taken. A guest picks dates on a listing page and books. Some listings are instant-book; others need host approval within 24 hours. Many hosts also list the same property on other platforms and connect the calendars through iCal feeds or a channel manager, so nights can become unavailable for reasons your system did not originate.

The one invariant that must never break: **for a given listing, no night belongs to two active reservations.**

Lifecycle (instant book):

```
HELD -> PAYMENT_PENDING -> CONFIRMED -> COMPLETED
  \           \                \
   \           \                +--> CANCELLED_BY_GUEST / CANCELLED_BY_HOST
    +-----------+--> EXPIRED (hold timed out)   PAYMENT_FAILED
```

Request-to-book adds `AWAITING_HOST -> (accepted) PAYMENT_PENDING | DECLINED | EXPIRED`.

### Scale

| Metric | Value |
|---|---|
| Active listings | 8 million |
| Nights booked per year | about 500 million |
| Average stay | 4 nights, so about 125 million bookings/year = 340,000/day (average 4/s, peak about 40/s) |
| Holds placed | about 3 per confirmed booking = 1 million/day (average 12/s, peak about 150/s) |
| Listing-page availability reads | 100 million/day (average 1,200/s, peak 6,000/s) |
| Search queries with dates | peak 15,000/s (served by the search tier, not by you) |
| Calendar horizon | 24 months: 8M x 730 = 5.84 billion listing-nights |
| Listing-night row | about 100 bytes with its primary-key index entry = about 580 GB for the horizon |
| Booking row | about 2 KB; 125M x 2 KB = 250 GB/year, 1.25 TB over 5 years before replication |
| External calendar feeds | 3 million, polled every 30 minutes = 144 million fetches/day (about 1,700/s); about 2% return a change = 2.9 million change events/day |

### Functional requirements

1. Check availability of a listing for a date range; place a hold; take payment; confirm.
2. Holds expire automatically (10 minutes for instant book) and release the nights.
3. Back-to-back stays are legal: one guest checks out on the 10th, the next checks in on the 10th.
4. Hosts can block and unblock nights; external feeds can block and unblock nights.
5. Guest and host cancellation release the nights.
6. Retried requests (flaky mobile networks, double taps) must not create a second booking or a second charge.

### Non-functional requirements

1. **Zero double-bookings** originating inside the platform.
2. A guest is never left charged without a confirmed booking.
3. Hold placement p99 under 200 ms; availability read p99 under 50 ms.
4. Availability 99.95% for booking; search may show slightly stale availability.
5. External calendar changes applied within 1 minute of being fetched.

---

## 2. Architecture and scale pressure tests

**A1. Source of truth and shard key.** What single structure is the authority for "is this night taken"? Shard by `listing_id`, `guest_id`, or `booking_id`? With your choice, how do you serve "my trips" for a guest, and which operations become cross-shard?

**A2. Search versus booking.** Search results come from an index that is seconds to minutes behind. A guest sees a listing as available, clicks through, and it is gone. Is this a bug? Where exactly is the consistency boundary, and what do you do to keep the stale-result rate tolerable?

**A3. Hot listing.** A stadium tour is announced. One listing 300 metres from the venue gets 500 booking attempts for the same weekend within one second. Describe what happens at the database under each of: row locks on per-night rows, an exclusion constraint, `SERIALIZABLE` with retries, and optimistic versioning. What protects the rest of the shard from this one listing?

**A4. Single points of failure.** Walk hold, pay, confirm, and expire. For each, say what happens if the database primary fails over mid-step, if the payment provider is down, and if the expiry sweeper stops running for an hour.

**A5. Calendar storage.** 5.84 billion listing-night rows. Is materialising a row per night sane? How do you partition it, keep it rolling forward, and get rid of the past? What is the alternative representation, and where would you use it?

**A6. Hold duration: latency versus throughput of inventory.** Product wants a 30-minute hold to improve conversion on slow payment methods. What does a longer hold cost, who can abuse it, and how do you bound the damage?

**A7. [Staff] Multi-region.** Guests are global; listings are local. Can two regions accept bookings for the same listing at once? If the listing's home region fails over to an asynchronously replicated standby, which bookings are at risk and how do you find them?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Long transaction around payment.** The first implementation:

```java
@Transactional
public Booking book(BookRequest r) {
    Listing listing = listings.findByIdForUpdate(r.listingId());        // SELECT ... FOR UPDATE
    if (reservations.countOverlapping(r.listingId(), r.checkIn(), r.checkOut()) > 0)
        throw new DatesUnavailableException();
    Reservation res = reservations.save(Reservation.confirmed(r));
    paymentClient.charge(r.guestId(), res.total());                      // 2-10 s; 3-D Secure can take minutes
    return bookings.save(Booking.from(res));
}
```

It is correct in the sense that it never double-books. List everything that is wrong with it in production: what other guests experience, what the database experiences while the session sits idle in a transaction, and the two ways it can leave a guest charged without a booking or booked without a charge.

**J2. Saga.** Redesign as hold, pay, confirm.
- Define each step, its local transaction, and its compensation.
- Orchestration or choreography here, and where does the saga's state live?
- Why authorise at pay and capture only after confirm?
- How does request-to-book (host has 24 hours) fit the same design?

**J3. Hold expiry versus payment success.** The hold expires at 12:10:00. The payment provider's success callback arrives at 12:10:01, while the sweeper is releasing the hold.
- What decides the winner, concretely?
- Describe the correct end state in both orderings.
- The nights were released and another guest already holds them when the payment success arrives. What now?
- [Staff] The payment call timed out at 12:09:58 and you do not know whether the authorisation succeeded. The hold expires in two seconds. What do you do with the hold?

**J4. State pattern.** Model the booking lifecycle for both instant book and request-to-book.
- Show the state interface and one concrete state.
- Expiry is caused by time, not by a user. How does a timed transition enter the state machine?
- A payment-success callback arrives for a booking that is already `EXPIRED`, and a duplicate confirm arrives for one that is already `CONFIRMED`. What does each state do?

**J5. Retrying serialization failures.** A teammate moved the booking transaction to `SERIALIZABLE` and added retries:

```java
@Retryable(retryFor = OptimisticLockingFailureException.class, maxAttempts = 5)
@Transactional(isolation = Isolation.SERIALIZABLE)
public Reservation hold(HoldRequest r) {
    if (reservations.countOverlapping(r.listingId(), r.checkIn(), r.checkOut()) > 0)
        throw new DatesUnavailableException();
    Reservation res = reservations.save(Reservation.held(r));
    emailClient.sendHoldConfirmation(r.guestId(), res);
    try {
        reservations.flush();
    } catch (DataAccessException e) {
        log.warn("conflict, retrying", e);
        return hold(r);
    }
    return res;
}
```

Find every defect. Then write the retry correctly: what to catch, where the retry sits relative to the transaction, what must not be inside the retried block, and how to back off.

**J6. Expiry sweeper.** Twelve pods each run a `@Scheduled` job every 5 seconds that expires overdue holds.
- How do the pods avoid processing the same hold, and why is that an optimisation rather than the safety mechanism?
- A release event from the sweeper must void the payment authorisation. Where does that remote call happen?
- The sweeper was down for an hour. What was the user-visible effect, if any, and why?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The classic double-booking.** PostgreSQL, default isolation, no locks:

```sql
BEGIN;
SELECT count(*) FROM reservation
 WHERE listing_id = 42 AND check_in < '2026-12-24' AND check_out > '2026-12-20'
   AND status IN ('HELD', 'CONFIRMED');          -- returns 0
INSERT INTO reservation (listing_id, check_in, check_out, status) VALUES (42, '2026-12-20', '2026-12-24', 'HELD');
COMMIT;
```

- Show the interleaving of two sessions that double-books.
- Does `REPEATABLE READ` fix it on PostgreSQL? On MySQL/InnoDB? Explain why in each case.
- Name the anomaly precisely.

**K2. Isolation levels.** Fill in, for PostgreSQL and for MySQL/InnoDB, which of these each level permits: non-repeatable read, phantom, lost update, write skew. Then explain how PostgreSQL `SERIALIZABLE` differs mechanically from MySQL `SERIALIZABLE`, and what error the application sees from each when two transactions conflict.

**K3. Locking nothing.** Someone changes the query in K1 to `SELECT ... FOR UPDATE`. On PostgreSQL the double-booking still happens. On MySQL it stops, but deadlocks appear. Explain both. What can you lock on PostgreSQL that does exist?

**K4. Running `SERIALIZABLE` in production.** You decide to try it on PostgreSQL.
- How does it detect conflicts without blocking?
- Give four operational rules a team must follow for it to be both correct and tolerable.
- After a deploy that dropped an index, the serialization-failure rate went from 0.5% to 40% with no change in traffic. Why?
- When is `SERIALIZABLE` the right tool, and when is a constraint the better one?

**K5. Making double-booking unrepresentable.** Design two schemas in which the database itself rejects an overlapping booking at any isolation level:
- (a) one row per reservation with a range exclusion constraint;
- (b) one row per listing-night.

For each: the DDL, how back-to-back stays work, how expired holds are handled, what error or signal the application gets on conflict, and how it deadlocks (if it can). Choose one for this system and defend it.

**K6. Index design.** Give the index and the query for each of:
- "Is listing L free for [check_in, check_out)?"
- "Of these 200 candidate listings, which are free for these dates?"
- "Find holds that have expired."
- "All active reservations overlapping a date range for listing L" on a table that stores `check_in` and `check_out` as two columns — why does a B-tree on `(listing_id, check_in, check_out)` not make the overlap predicate efficient, and what does?
- Why does date-filtered geo search not run against this database at all?

**K7. Out-of-order calendar sync.** An external feed for listing 42 is fetched at 10:00:00 (a slow response that completes at 10:00:40) and again at 10:05:00 (completes at 10:05:01). Between the two, the host accepted a booking on the other platform. The fetch results travel through Kafka with retries. The 10:00 snapshot is applied **after** the 10:05 snapshot, the external block disappears, and a guest books those nights on your platform.
- List the distinct ways the two results can be applied in the wrong order.
- Why can you not order them by timestamps inside the feed?
- Design the ordering guard: what is the version, who assigns it, where is it checked, and what Kafka key do you use?

**K8. [Staff] Feeds that lie.** A full-calendar snapshot implies deletions by absence.
- The remote server returns HTTP 200 with an empty or truncated body. What happens with a naive apply, and what are your guards?
- Your own booking is exported to the other platform, which re-exports it in its feed, which you import as an external block. The guest then cancels on your platform. What goes wrong, and how do you break the loop?
- An imported external block overlaps a booking you already confirmed. Which one wins in your database, and what is the honest statement about whether cross-platform double-booking can be eliminated?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Wrap it in a transaction" or "use SERIALIZABLE" with no retry; believes `SELECT FOR UPDATE` locks rows that do not exist; charges the card inside the database transaction; trusts feed timestamps |
| Senior | Names write skew and explains why snapshot isolation allows it; gives a constraint-based design with correct DDL and half-open ranges; hold/pay/confirm saga with authorise-then-capture and a conditional confirm; retries 40001 around the whole transaction; version guard on calendar snapshots |
| Staff | All of the above plus: PostgreSQL versus InnoDB locking differences from memory; predicate-lock escalation and why a missing index raises abort rates; lazy expiry so correctness does not depend on the sweeper; unknown payment outcome at hold expiry; mass-unblock and echo-loop guards; states plainly which double-bookings cannot be prevented and how the window is minimised |
