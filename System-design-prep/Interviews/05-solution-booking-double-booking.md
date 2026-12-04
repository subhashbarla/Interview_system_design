# 05 — Solution: Booking Without Double-Booking (Airbnb)

Staff-level reference guide for `05-problem-booking-double-booking.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Make double-booking unrepresentable in the schema instead of trying to out-think isolation levels. Every listing-night is a pre-materialised row; taking nights is a short `READ COMMITTED` transaction that locks those rows in date order and flips them from `AVAILABLE` to `HELD`. Because the rows already exist, the phantom problem becomes an ordinary row-lock problem. Payment happens outside any database transaction as the middle step of a hold, authorise, confirm saga whose state is the booking row; every step is a conditional update, so a hold expiry and a payment success racing each other are decided by a row lock. Expiry is evaluated lazily at read and write time, so correctness never depends on the sweeper. External calendar snapshots carry a per-feed fetch sequence assigned by us and are applied only if newer than the last applied one.

---

## 1. High-level design

```
   Guest app / web                       Host app            Other platforms (iCal, channel managers)
        |                                    |                         ^            |
        v                                    v                         | export     | poll / webhook
   +-----------------------------------------------+                   |            v
   |      API Gateway (authn, rate limits)         |             +-------------------------+
   +------+-----------------------+----------------+             | Calendar Sync Fetchers  |
          | search with dates     | book / hold / confirm        | single-flight per feed, |
          v                       v                              | conditional GET, seq    |
   +--------------+     +---------------------------+            +------------+------------+
   | Search tier  |     | Reservation Service       |                         |
   | geo index +  |     | Spring Boot, Java 21      |                         v
   | availability |     | Saga orchestrator + State |            +-------------------------+
   | bitmap per   |     +----+---------------+------+            | Kafka calendar.sync     |
   | listing      |          |               |                   | key = listing_id        |
   +------^-------+          | short local   | authorise / void  +------------+------------+
          |                  | transactions  | / capture (no DB tx)           |
          |                  v               v                                v
          |     +---------------------+  +-----------+           +-------------------------+
          |     | PostgreSQL shards   |  | Payments  |           | Calendar Sync Applier   |
          |     | by listing_id       |  | service   |           | version-guarded diff    |
          |     | calendar_night,     |  +-----------+           +------------+------------+
          |     | booking, outbox     |<----------------------------------------+
          |     +----------+----------+
          |                | outbox -> CDC (topic 01)
          |                v
          |     +---------------------+       +--------------------+
          +-----| Kafka               |------>| Guest "my trips"   |
                | booking.events      |       | read model, notifs |
                +---------------------+       +--------------------+

   Hold-expiry sweeper (every pod, SKIP LOCKED) -> same conditional transitions as everyone else
```

### Write flow (instant book)

1. **Hold** — `POST /v1/listings/{id}/holds`. One transaction on the listing's shard, a few milliseconds:
   lock the listing's nights in the range in date order; verify every night is bookable (available, or held with an expired hold); insert the booking as `HELD`; mark the nights `HELD` with `hold_expires_at = now() + 10 min`; insert the outbox row. Commit.
2. **Pay** — move the booking to `PAYMENT_PENDING` (short transaction, extends the hold), then call the payment service to **authorise** with a deterministic idempotency key. No database connection is held during the call.
3. **Confirm** — on authorisation success (synchronous response or webhook): one transaction that conditionally moves `PAYMENT_PENDING -> CONFIRMED` and the nights `HELD -> BOOKED`, verifying it still owns every night. Commit. Then **capture** asynchronously.
4. **Compensate** — authorisation failure, expiry, or a lost confirm race: release the nights (if still owned) and void the authorisation.

### Read flow

- Listing page calendar: `calendar_night` range read by primary key, served from a replica or a short-TTL cache; staleness is harmless because the hold step re-checks under lock.
- Search with dates: the search tier, which keeps a per-listing availability bitmap updated from `booking.events`. Never the booking database.
- "My trips": a guest-keyed read model built from `booking.events`.

---

## 2. Low-level design

### API contracts

```
POST /v1/listings/{listingId}/holds
Headers: Idempotency-Key: <uuid>
Body:    { "guestId": 881, "checkIn": "2026-12-20", "checkOut": "2026-12-24", "guests": 2 }
201:     { "bookingId": 90412, "status": "HELD", "holdExpiresAt": "2026-11-30T12:10:00Z",
           "total": {"amountMinor": 64000, "currency": "USD"} }
409:     { "code": "DATES_UNAVAILABLE", "unavailableNights": ["2026-12-22"] }
503:     { "code": "BUSY_RETRY" }  + Retry-After        # lock timeout or retry budget exhausted

POST /v1/bookings/{bookingId}/payment      { "paymentMethodId": "pm_1" }
202:     { "status": "PAYMENT_PENDING", "nextAction": { "type": "3DS", "url": "..." } }

POST /internal/v1/payment-callbacks        # from the payments service, idempotent
GET  /v1/bookings/{bookingId}
GET  /v1/listings/{listingId}/calendar?from=2026-12-01&to=2027-01-01
DELETE /v1/bookings/{bookingId}            # cancel; releases nights per policy
```

Dates are **half-open**: `[checkIn, checkOut)`. A stay from the 20th to the 24th occupies the nights of the 20th, 21st, 22nd, 23rd. The next guest may check in on the 24th.

### Schemas (PostgreSQL, sharded by `listing_id`)

```sql
-- Source of truth for availability. One row per listing per night, materialised 24 months ahead.
CREATE TABLE calendar_night (
    listing_id       BIGINT       NOT NULL,
    night            DATE         NOT NULL,
    state            VARCHAR(12)  NOT NULL DEFAULT 'AVAILABLE',   -- AVAILABLE | HELD | BOOKED | BLOCKED
    booking_id       BIGINT,                                      -- set when HELD or BOOKED
    block_source     VARCHAR(40),                                 -- 'HOST' or 'FEED:<feed_id>' when BLOCKED
    hold_expires_at  TIMESTAMPTZ,                                 -- set when HELD
    price_minor      INT          NOT NULL,
    min_nights       SMALLINT     NOT NULL DEFAULT 1,
    PRIMARY KEY (listing_id, night),
    CHECK ((state IN ('HELD', 'BOOKED')) = (booking_id IS NOT NULL))
) PARTITION BY RANGE (night);                                     -- monthly partitions; past months dropped

CREATE TABLE booking (
    booking_id        BIGINT       PRIMARY KEY,                   -- shard bits embedded, as in topic 01
    listing_id        BIGINT       NOT NULL,
    guest_id          BIGINT       NOT NULL,
    check_in          DATE         NOT NULL,
    check_out         DATE         NOT NULL,
    status            VARCHAR(20)  NOT NULL,
    version           INT          NOT NULL DEFAULT 0,
    hold_expires_at   TIMESTAMPTZ,
    payment_ref       VARCHAR(64),
    total_minor       BIGINT       NOT NULL,
    currency          CHAR(3)      NOT NULL,
    idempotency_key   UUID         NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CHECK (check_out > check_in),
    UNIQUE (listing_id, idempotency_key)
);

-- Sweeper: only the handful of live holds are indexed.
CREATE INDEX ix_booking_expiring ON booking (hold_expires_at)
    WHERE status IN ('HELD', 'PAYMENT_PENDING', 'AWAITING_HOST');

-- Host dashboard / overlap lookups: range condition on check_out, filter on check_in (see K6).
CREATE INDEX ix_booking_listing_active ON booking (listing_id, check_out)
    WHERE status IN ('HELD', 'PAYMENT_PENDING', 'AWAITING_HOST', 'CONFIRMED');

-- External calendar feeds.
CREATE TABLE calendar_feed (
    feed_id            BIGINT PRIMARY KEY,
    listing_id         BIGINT       NOT NULL,
    url                TEXT         NOT NULL,
    etag               TEXT,
    last_fetch_seq     BIGINT       NOT NULL DEFAULT 0,           -- assigned when a fetch starts
    last_applied_seq   BIGINT       NOT NULL DEFAULT 0,           -- highest snapshot applied
    last_block_count   INT          NOT NULL DEFAULT 0,
    fetch_lease_until  TIMESTAMPTZ                                -- single-flight per feed
);
```

The alternative schema, a range exclusion constraint, is shown and compared in K5.

### Key classes: State pattern for the booking lifecycle

```java
public enum BookingStatus {
    HELD, AWAITING_HOST, PAYMENT_PENDING, CONFIRMED, COMPLETED,
    EXPIRED, DECLINED, PAYMENT_FAILED, CANCELLED_BY_GUEST, CANCELLED_BY_HOST;

    public boolean holdsNights() {
        return this == HELD || this == AWAITING_HOST || this == PAYMENT_PENDING || this == CONFIRMED;
    }
}

public sealed interface BookingCommand
        permits StartPayment, HostAccepted, HostDeclined, PaymentAuthorised, PaymentDeclined, Expire, Cancel {
    long bookingId();
}
public record PaymentAuthorised(long bookingId, String paymentRef) implements BookingCommand {}
public record Expire(long bookingId, Instant observedAt) implements BookingCommand {}       // issued by the sweeper
// ...

/** What the saga must do after the state change commits. */
public enum FollowUp { NONE, RELEASE_NIGHTS, MARK_NIGHTS_BOOKED, VOID_AUTHORISATION, CAPTURE, EXTEND_HOLD }

public record Outcome(BookingStatus next, Set<FollowUp> followUps, boolean noop) {
    public static Outcome to(BookingStatus next, FollowUp... f) { return new Outcome(next, Set.of(f), false); }
    public static Outcome stay(FollowUp... f)                    { return new Outcome(null, Set.of(f), false); }
    public static Outcome noop()                                 { return new Outcome(null, Set.of(), true); }
}

public interface BookingState {
    BookingStatus status();
    Outcome on(Booking booking, BookingCommand cmd, Instant now);
}

@Component
final class PaymentPendingState implements BookingState {
    @Override public BookingStatus status() { return BookingStatus.PAYMENT_PENDING; }

    @Override
    public Outcome on(Booking b, BookingCommand cmd, Instant now) {
        return switch (cmd) {
            case PaymentAuthorised c -> Outcome.to(BookingStatus.CONFIRMED, FollowUp.MARK_NIGHTS_BOOKED, FollowUp.CAPTURE);
            case PaymentDeclined c   -> Outcome.to(BookingStatus.PAYMENT_FAILED, FollowUp.RELEASE_NIGHTS);
            case Expire c when !now.isBefore(b.getHoldExpiresAt())
                                     -> Outcome.to(BookingStatus.EXPIRED, FollowUp.RELEASE_NIGHTS, FollowUp.VOID_AUTHORISATION);
            case Expire c            -> Outcome.noop();                       // hold was extended; sweeper is early
            case Cancel c            -> Outcome.to(BookingStatus.CANCELLED_BY_GUEST, FollowUp.RELEASE_NIGHTS, FollowUp.VOID_AUTHORISATION);
            case StartPayment c      -> Outcome.noop();                       // double tap
            default -> throw new IllegalBookingTransitionException(status(), cmd);
        };
    }
}

@Component
final class ExpiredState implements BookingState {
    @Override public BookingStatus status() { return BookingStatus.EXPIRED; }

    @Override
    public Outcome on(Booking b, BookingCommand cmd, Instant now) {
        return switch (cmd) {
            case PaymentAuthorised c -> Outcome.stay(FollowUp.VOID_AUTHORISATION);   // money arrived too late: give it back
            default -> Outcome.noop();
        };
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Availability invariant | Per-night rows, primary key `(listing_id, night)`, row locks at `READ COMMITTED` | The rows pre-exist, so there is something to lock; no phantoms to reason about; per-night price and rules need the rows anyway; portable and shard-friendly | **Exclusion constraint on a range**: elegant and a single row per stay; kept as the recommended design when there is no per-night data (K5). **`SERIALIZABLE` over check-then-insert**: correct, but turns contention into aborts and makes correctness depend on every transaction using it. **Redis distributed lock**: a lock that can expire during a pause, guarding a database that can enforce the rule itself |
| Database | PostgreSQL, sharded by `listing_id` | Calendar and bookings for a listing are co-located, so every booking step is a single-shard transaction | **Shard by guest or booking id**: the invariant spans a listing's rows; it would need cross-shard coordination. **Cassandra / DynamoDB**: conditional writes work for one item; an atomic multi-night claim is a multi-item transaction with tighter limits and higher cost |
| Payment coordination | Orchestrated saga; the booking row is the saga state | A payment takes seconds to minutes; no lock or connection is held across it; every step is retryable | **One long transaction** (J1). **Two-phase commit with the payment provider**: not offered by any provider, and it would hold locks for the duration of 3-D Secure. **Choreography**: workable, but the hold/expiry/confirm rules end up spread over several consumers |
| Hold expiry | Lazy expiry in the claim predicate plus a sweeper | A stale hold never blocks a new booking even if the sweeper is down | **Sweeper only**: availability of inventory depends on a batch job. **Redis key TTL as the hold**: two sources of truth for one invariant |
| Events | Outbox + CDC to Kafka (topic 01) | Search index, read models, notifications, payment void/capture workers | Dual write |
| Calendar sync transport | Kafka `calendar.sync`, key = `listing_id` | Buffers 1,700 fetches/s; all feeds of one listing apply serially | Applying inline in the fetcher: couples slow remote servers to database transactions |
| Search with dates | Search tier with a per-listing availability bitmap | Geo + date + filters at 15,000/s | Running it on the booking shards: scatter-gather over every shard for every search |

---

## 4. Production code and configuration

### 4.1 Placing a hold: ordered row locks, lazy expiry, idempotency checked under the lock

```java
public interface CalendarNightRepository extends JpaRepository<CalendarNight, CalendarNightId> {

    /** Locks the nights in date order. Consistent order across transactions prevents deadlocks. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
        select n from CalendarNight n
         where n.id.listingId = :listingId and n.id.night >= :checkIn and n.id.night < :checkOut
         order by n.id.night
        """)
    List<CalendarNight> lockRange(long listingId, LocalDate checkIn, LocalDate checkOut);

    @Modifying
    @Query(value = """
        UPDATE calendar_night
           SET state = 'HELD', booking_id = :bookingId, hold_expires_at = :expiresAt, block_source = NULL
         WHERE listing_id = :listingId AND night >= :checkIn AND night < :checkOut
           AND (state = 'AVAILABLE' OR (state = 'HELD' AND hold_expires_at < now()))
        """, nativeQuery = true)
    int claim(long listingId, LocalDate checkIn, LocalDate checkOut, long bookingId, Instant expiresAt);

    @Modifying
    @Query(value = """
        UPDATE calendar_night SET state = 'BOOKED', hold_expires_at = NULL
         WHERE listing_id = :listingId AND night >= :checkIn AND night < :checkOut
           AND booking_id = :bookingId AND state = 'HELD'
        """, nativeQuery = true)
    int markBooked(long listingId, LocalDate checkIn, LocalDate checkOut, long bookingId);

    @Modifying
    @Query(value = """
        UPDATE calendar_night SET state = 'AVAILABLE', booking_id = NULL, hold_expires_at = NULL
         WHERE listing_id = :listingId AND night >= :checkIn AND night < :checkOut
           AND booking_id = :bookingId
        """, nativeQuery = true)
    int release(long listingId, LocalDate checkIn, LocalDate checkOut, long bookingId);
}

@Component
class HoldExecutor {
    private static final Duration HOLD_TTL = Duration.ofMinutes(10);
    private final CalendarNightRepository calendar;
    private final BookingRepository bookings;
    private final OutboxRepository outbox;
    private final PriceCalculator prices;
    private final Clock clock;

    @Transactional(timeout = 2)                       // READ COMMITTED; a few milliseconds of local SQL only
    public Booking placeHold(HoldRequest r) {
        // 1. Serialise all contenders for these nights. Rows exist, so there is something to lock.
        List<CalendarNight> nights = calendar.lockRange(r.listingId(), r.checkIn(), r.checkOut());

        // 2. Idempotency AFTER the lock: a concurrent retry of the same request waited on the lock
        //    and now sees the first attempt's committed booking instead of "dates unavailable".
        Optional<Booking> prior = bookings.findByListingIdAndIdempotencyKey(r.listingId(), r.idempotencyKey());
        if (prior.isPresent()) return prior.get();

        // 3. Check under lock. Missing rows (beyond the horizon) are not bookable.
        Instant now = clock.instant();
        long expected = ChronoUnit.DAYS.between(r.checkIn(), r.checkOut());
        List<LocalDate> taken = nights.stream().filter(n -> !n.bookableAt(now)).map(CalendarNight::night).toList();
        if (nights.size() != expected || !taken.isEmpty()) throw new DatesUnavailableException(taken);

        // 4. Claim. The predicate repeats the rule, so the row count is a second, independent check.
        Instant expiresAt = now.plus(HOLD_TTL);
        Booking booking = bookings.save(Booking.held(r, prices.total(nights), expiresAt));
        int claimed = calendar.claim(r.listingId(), r.checkIn(), r.checkOut(), booking.getBookingId(), expiresAt);
        if (claimed != expected) throw new IllegalStateException("claimed " + claimed + " of " + expected);

        outbox.save(OutboxRecord.of("booking", booking, BookingEvent.held(booking)));    // topic 01
        return booking;
    }
}
```

Session settings come from the datasource, as in topic 01: `lock_timeout=500ms`, `statement_timeout=1500ms`, `idle_in_transaction_session_timeout=5s`. A lock timeout surfaces as SQLSTATE `55P03` and is returned to the client as `503 BUSY_RETRY`.

### 4.2 Confirm and expire: the same conditional transition, so the race has one winner

```java
@Component
class BookingTransitionExecutor {
    private final BookingRepository bookings;
    private final CalendarNightRepository calendar;
    private final BookingStates states;
    private final OutboxRepository outbox;
    private final Clock clock;

    /** Used by the payment callback, the sweeper, host actions, and cancellations alike. */
    @Transactional(timeout = 2)
    public Booking apply(BookingCommand cmd) {
        Booking b = bookings.findById(cmd.bookingId()).orElseThrow(BookingNotFoundException::new);
        Outcome o = states.of(b.getStatus()).on(b, cmd, clock.instant());
        if (o.noop()) return b;

        if (o.next() != null) {
            b.moveTo(o.next());
            bookings.saveAndFlush(b);                 // UPDATE ... WHERE booking_id=? AND version=?  (loser gets 0 rows)
        }
        if (o.followUps().contains(FollowUp.MARK_NIGHTS_BOOKED)) {
            int n = calendar.markBooked(b.getListingId(), b.getCheckIn(), b.getCheckOut(), b.getBookingId());
            if (n != b.nightCount()) throw new HoldLostException(b.getBookingId());   // rolls back; caller compensates
        }
        if (o.followUps().contains(FollowUp.RELEASE_NIGHTS)) {
            calendar.release(b.getListingId(), b.getCheckIn(), b.getCheckOut(), b.getBookingId());
        }
        // VOID_AUTHORISATION / CAPTURE are remote calls: recorded as events, executed by a worker after commit.
        outbox.save(OutboxRecord.of("booking", b, BookingEvent.of(b, o.followUps())));
        return b;
    }
}

@Service
public class BookingSaga {                              // not transactional
    private final BookingTransitionExecutor executor;
    private final TransactionRetrier retrier;
    private final PaymentVoidQueue voids;

    public Booking onPaymentAuthorised(long bookingId, String paymentRef) {
        try {
            return retrier.run(() -> executor.apply(new PaymentAuthorised(bookingId, paymentRef)));
        } catch (HoldLostException e) {
            // Nights were reclaimed after the hold lapsed. Never keep money for a booking we cannot honour.
            voids.enqueue(bookingId, paymentRef, "booking-" + bookingId + "-void");
            return retrier.run(() -> executor.apply(new Expire(bookingId, Instant.now())));
        }
    }
}
```

### 4.3 Retrying serialization failures and deadlocks correctly

```java
@Component
public class TransactionRetrier {
    private static final int MAX_ATTEMPTS = 4;

    /** The supplier must be a call through a transactional proxy: one attempt = one whole transaction. */
    public <T> T run(Supplier<T> transactionalCall) {
        for (int attempt = 1; ; attempt++) {
            try {
                return transactionalCall.get();        // includes the commit, where 40001 often surfaces
            } catch (RuntimeException e) {
                if (!isTransient(e) || attempt == MAX_ATTEMPTS) throw e;
                long capMs = 10L << attempt;           // 20, 40, 80 ms
                sleep(ThreadLocalRandom.current().nextLong(capMs / 2, capMs + 1));   // jitter: contenders must not retry in step
            }
        }
    }

    /** 40001 serialization_failure, 40P01 deadlock_detected. Also covers optimistic version conflicts. */
    static boolean isTransient(Throwable t) {
        if (t instanceof OptimisticLockingFailureException) return true;
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof SQLException s
                    && ("40001".equals(s.getSQLState()) || "40P01".equals(s.getSQLState()))) return true;
        }
        return false;
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException ie) { Thread.currentThread().interrupt(); throw new IllegalStateException(ie); }
    }
}
```

Matching on the SQLSTATE in the cause chain is deliberate: which Spring exception class a 40001 becomes depends on the Spring version, the JPA provider's translation, and whether it surfaced on a statement or at commit. The SQLSTATE does not vary.

### 4.4 Hold-expiry sweeper

```java
@Component
class HoldExpirySweeper {
    private final BookingRepository bookings;
    private final BookingSagaCommands commands;       // goes through BookingTransitionExecutor

    @Scheduled(fixedDelay = 5000)
    public void sweep() {
        // Read-only pick; the grace period avoids fighting a payment callback that is milliseconds late.
        List<Long> due = bookings.findExpiredIds(200);
        due.forEach(id -> commands.expire(id));       // each in its own short transaction; state machine decides
    }
}
```

```sql
-- findExpiredIds, run in its own short transaction
SELECT booking_id FROM booking
 WHERE status IN ('HELD', 'PAYMENT_PENDING', 'AWAITING_HOST')
   AND hold_expires_at < now() - interval '15 seconds'
 ORDER BY hold_expires_at
 LIMIT :n
 FOR UPDATE SKIP LOCKED;
```

### 4.5 Applying an external calendar snapshot

```java
public record FeedSnapshot(long feedId, long listingId, long fetchSeq, Instant fetchedAt,
                           boolean complete, List<ExternalBlock> blocks) {}

@Component
class CalendarSnapshotApplier {
    private final CalendarFeedRepository feeds;
    private final CalendarNightRepository calendar;
    private final SyncConflictRepository conflicts;

    @Transactional(timeout = 5)
    public void apply(FeedSnapshot s) {
        if (!s.complete()) return;                                      // truncated body: never infer deletions from it

        // Order guard AND per-feed mutex: the row update blocks a concurrent applier of the same feed.
        //   UPDATE calendar_feed SET last_applied_seq = :seq
        //    WHERE feed_id = :feedId AND last_applied_seq < :seq
        if (feeds.advance(s.feedId(), s.fetchSeq()) == 0) return;       // older or duplicate snapshot: drop

        String source = "FEED:" + s.feedId();
        Set<LocalDate> wanted = s.nightsWithinHorizon();
        Set<LocalDate> current = calendar.findNightsBlockedBy(s.listingId(), source);

        Set<LocalDate> toUnblock = Sets.difference(current, wanted);
        if (looksLikeMassUnblock(current.size(), toUnblock.size())) {   // e.g. > 50% of 10+ blocked nights
            feeds.quarantine(s.feedId(), s.fetchSeq());                 // keep blocks; require two consecutive agreeing fetches
            return;
        }

        // Only AVAILABLE nights can be blocked; only nights blocked by THIS feed can be unblocked.
        Set<LocalDate> toBlock = Sets.difference(wanted, current);
        Set<LocalDate> blocked = calendar.blockIfAvailable(s.listingId(), toBlock, source);
        calendar.unblock(s.listingId(), toUnblock, source);

        Sets.difference(toBlock, blocked).forEach(night ->              // night already HELD/BOOKED natively
                conflicts.record(s.listingId(), night, s.feedId()));    // cannot be auto-resolved: notify host
    }
}
```

Listener configuration follows topic 01 (cooperative assignor, small batches, no remote calls on the poll thread). The fetchers, not the appliers, talk to remote servers.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Source of truth and shard key

**Source of truth:** `calendar_night`, one row per listing per night. The booking row describes the reservation; the night rows decide who owns the night. Everything else (search index, cached calendars, guest read models) is derived.

**Shard by `listing_id`.** The invariant is "per listing", so every row that participates in it must be on one shard: the listing's nights, its bookings, its feeds. Hold, confirm, release, and calendar sync are then single-shard local transactions.

| Key | Consequence |
|---|---|
| `listing_id` | Invariant enforceable locally. Guest views need a read model |
| `guest_id` | "My trips" is local; the availability check for a listing spans every shard. Unworkable |
| `booking_id` | Uniform spread, but two overlapping bookings for one listing land on different shards and no local constraint can see both (same trap as topic 01, A3) |

Cross-shard items: "my trips" (guest-keyed read model from `booking.events`), a rule such as "a guest cannot hold two overlapping stays" (enforce in the guest-keyed store as a soft rule, or accept it as a fraud signal rather than an invariant), and host dashboards across many listings (scatter-gather over a handful of shards, or a host-keyed read model).

Skew: a listing has at most 730 nights and a few hundred bookings a year, so no listing is big. Skew is about bursts of contention (A3), not data size.

#### A2. Search versus booking

Not a bug; it is the chosen consistency boundary. Search is available-and-stale; the **hold** is the single consistent decision point. Nothing before the hold reserves anything.

To keep the stale rate tolerable:
- Update the search availability bitmap from `booking.events` within seconds; holds count as unavailable.
- Re-validate availability for the top results of a page against a cached calendar (cheap primary-key range reads) before rendering.
- The listing page reads the calendar fresh enough (replica or 5–10 s cache) that most stale results are caught before checkout.
- When the hold fails, return the unavailable nights and offer adjacent dates or similar listings.

Measure it: the rate of `DATES_UNAVAILABLE` at the hold step, split by where the guest came from. A rising rate means index lag, not a locking bug.

Do not try to make search strongly consistent. It would put the booking shards on the path of 15,000 searches/s to save a small fraction of guests one failed click.

#### A3. Hot listing

500 attempts, one weekend, one second:

| Mechanism | What happens |
|---|---|
| **Per-night row locks** (chosen) | All 500 queue on the lock for the first night. The winner commits in a few milliseconds. Each waiter then acquires the lock, re-reads the row (now `HELD`), fails the check, and rolls back in about a millisecond. Total drain time is around a second. Waiters past `lock_timeout` (500 ms) get `BUSY_RETRY`. One success, zero aborts-and-retries, deterministic |
| **Exclusion constraint** | The first insert proceeds. Conflicting inserts wait on the first transaction, then fail with `23P01` when it commits. Similar queueing behaviour, failure reported as a constraint violation |
| **`SERIALIZABLE` + retries** | Nobody blocks. All 500 read "no overlap" and insert. One commits; up to 499 fail with `40001`, back off, and retry; on the retry they see the committed hold and fail cleanly. Correct, but roughly double the work and a burst of retries exactly when the shard is busiest |
| **Optimistic version on a per-listing row** | Like `SERIALIZABLE` for this purpose, with the added cost that bookings for **different** dates of the same listing also conflict |

**Protecting the shard:** every waiter occupies a database connection. 500 waiters against a pool of tens means other listings on the shard start waiting for connections. Bulkheads:
- A per-listing concurrency limit in the service (for example 4 in flight per listing; the rest are rejected immediately with `BUSY_RETRY`), implemented as a striped semaphore or a short Redis counter.
- A cheap pre-check against the cached calendar: once the first hold's event has updated the cache, later attempts are rejected without touching the primary.
- `lock_timeout` so nobody waits long, and a small fail-fast pool timeout (topic 01).
- Edge rate limits per guest and per device for bot traffic.

#### A4. Single points of failure

| Step | Database primary fails over | Payment provider down | Sweeper stopped for an hour |
|---|---|---|---|
| Hold | In-flight transaction is lost or its outcome is unknown; the client retries with the same idempotency key and either finds the committed hold or creates it. 10–30 s of holds failing for that shard | No effect | No effect on correctness: expired holds are reclaimed lazily by the next claim |
| Pay | Booking stays `PAYMENT_PENDING` | Authorisation fails or times out; circuit breaker opens; guest is told to retry within the hold window; holds simply expire | — |
| Confirm | The callback handler gets an error and the payments service redelivers; the conditional transition makes redelivery safe | Confirm does not need the provider. Capture is queued and retried later (authorisations stay valid for days) | — |
| Expire | Sweeper retries next tick | Voids queue up; they are idempotent and can be hours late | Nights still become bookable on time (lazy expiry). Bookings linger in `HELD`/`PAYMENT_PENDING` status, the search index is not told the nights are free, and authorisations are voided late. Stale search results, not lost inventory at the source of truth |

Replication: a confirmed booking lost in a failover is a future double-booking, so the booking shards use synchronous replication to a second zone. The cross-region story is A7.

#### A5. Calendar storage

It is sane. 5.84 billion rows at about 100 bytes is roughly 580 GB in total, around 18 GB per shard across 32 shards. Rows are narrow, access is by primary-key range, and the hot set (the next 90 days of popular listings) fits in memory.

- **Partitioning:** range by `night`, monthly. The partition key is part of the primary key, so uniqueness holds. Queries always carry a date range, so pruning works. Past months are detached and dropped: no mass deletes, no vacuum debt.
- **Rolling forward:** a nightly job inserts the new last day for every listing (8 million rows a day, in batches, `ON CONFLICT DO NOTHING`), and creates partitions three months ahead. New listings are materialised on creation.
- **A missing row means not bookable**, never "available by default". A lagging materialisation job must fail closed.
- **Why rows and not ranges of availability:** price, minimum stay, and check-in rules vary per night; and a row per night gives the lock target.

**Alternative: bitmaps.** One bit per night per listing (a 24-month horizon is 92 bytes per listing; 8 million listings is under 1 GB). Excellent for the **search tier**, where "are nights 20–23 all free" is a mask comparison. Poor as the source of truth: updating a bitmap is a read-modify-write on one row, so every booking of a listing contends on that row, and per-night attributes still need a home.

#### A6. Hold duration

The hold is inventory taken off the market without revenue. Longer holds raise conversion for slow payment methods and cost:

- **Lost sales:** at 3 holds per booking, two thirds of holds are abandoned. Each abandoned hold removes those nights from sale for the full TTL. On high-demand dates that is real money, and other guests see "unavailable" for something that frees up 30 minutes later.
- **Abuse:** a competitor or bot can keep a listing permanently held by re-holding on expiry at no cost.
- **Stale search:** more churn between held and available flows through the index.

Bounds:
- Two-stage TTL: a short hold (10 minutes) to reach payment; extend only once a payment has actually started (`PAYMENT_PENDING`), with a longer cap for methods that need it (3-D Secure, bank redirects).
- Limits per guest: active holds overall, and re-holds of the same listing and dates within a window.
- Require a logged-in, verified account before a hold.
- Shorten the TTL dynamically for high-demand dates.
- Track hold-to-book conversion per payment method and tune from data.

#### A7. [Staff] Multi-region

**No two regions may accept bookings for one listing.** "At most one booking per night" is not an invariant that survives independent writes and later merging; there is no merge function that turns two confirmed bookings into one without telling a guest they have lost their stay. It needs coordination, so each listing has a single home region (near the property) that owns its writes. A guest in Europe booking a listing in the US pays an extra 100–150 ms on the hold and confirm calls, which is invisible in a checkout flow. Reads (calendar, search) are served locally from replicas and the search tier.

**Region failover with asynchronous replication:** transactions committed in the last moments before the failure may be missing on the standby. The dangerous ones:
- A **confirmed** booking that is missing: the nights look free, someone else books them. A double-booking discovered when the old region returns or when the first guest arrives.
- A released hold that is missing: harmless, the lazy expiry reclaims it.

Mitigations, in order of preference:
1. Synchronous replication across zones within the region covers the common failures; cross-region failover is for regional disasters only.
2. After a cross-region promotion, run a **reconciliation before reopening bookings for the affected listings**: the payments service is an independent record. Every authorisation and capture carries the booking id, listing, and dates in its metadata. Any payment in the loss window without a matching booking row is re-inserted (or, if its nights have been taken since, escalated to support). Until that completes, listings touched in the window are booking-frozen; the window is seconds of data, so the set is small.
3. The outbox and Kafka are a second independent record of what was confirmed, if the events were shipped.
4. Fence the old region with an epoch in the shard map so it cannot accept writes when it comes back; diff its unreplicated tail against the new primary.

State the trade-off: synchronous cross-region commit would remove the risk and add tens of milliseconds to every write and a dependency on the inter-region link. For a low-write-rate, high-value operation like booking, that is a defensible choice too; say which you pick and why.

### Java, Spring Boot, and concurrency

#### J1. Long transaction around payment

The transaction, and with it a row lock on the listing and a database connection, stays open for the whole payment call.

**What other guests experience:** anyone booking **any dates** on that listing blocks behind the `FOR UPDATE` on the listing row for 2–10 seconds, or minutes during 3-D Secure. With a lock timeout they see errors; without one they hang.

**What the database experiences:**
- The session is `idle in transaction` while waiting on the network. It holds a connection (pool exhaustion is topic 01, J1) and its locks.
- An open transaction holds back the oldest-snapshot horizon. Vacuum cannot remove dead rows newer than that horizon in **any** table, so a steady stream of multi-second transactions means table and index bloat across the database.
- If you set `idle_in_transaction_session_timeout`, the server kills the session mid-payment, which leads straight to the next point.
- Under `SERIALIZABLE`, a long transaction widens the window in which it can conflict and be aborted.

**How it loses money or bookings:**
- **Charged, not booked:** the charge succeeds, then the commit fails (connection dropped, session killed by a timeout, failover, deadlock victim, pod killed in a deploy). The database rolls back the reservation; the provider keeps the money. A database rollback cannot undo an HTTP call.
- **Booked, not charged, or double-charged:** the charge call times out. The outcome is unknown. Rolling back abandons a charge that may have succeeded; committing confirms a booking that may be unpaid; a naive retry of the whole method may charge twice (topic 02).

Also: the reservation is inserted as `CONFIRMED` before money moved, and the method mixes a local invariant with a remote side effect that has completely different failure semantics. The fix is structural (J2), not a longer timeout.

#### J2. Saga

| Step | Local transaction | Compensation |
|---|---|---|
| 1. Hold | Lock nights, insert booking `HELD`, mark nights `HELD` with expiry, outbox | Release nights, booking `EXPIRED` / `CANCELLED` |
| 2. Start payment | `HELD -> PAYMENT_PENDING`, extend expiry | Same as step 1 |
| 3. Authorise | None (remote call, idempotency key `booking-<id>-auth`) | Void the authorisation |
| 4. Confirm | `PAYMENT_PENDING -> CONFIRMED`, nights `HELD -> BOOKED`, verify all nights still owned | None needed: this is the commit point (the pivot). After it, only business cancellation applies |
| 5. Capture | None (remote, retried until it succeeds) | Refund, only through the cancellation flow |

Steps before the pivot are compensable; steps after it must be retryable until they succeed. Capture is safe to retry for days because an authorisation reserves the funds.

**Orchestration.** The Reservation Service drives the steps and the booking row is the saga's durable state: `status`, `hold_expires_at`, `payment_ref`, `version`. Any pod can resume any booking from the row alone. Choreography would spread "what happens when a hold expires while a payment is pending" across services; an invariant-heavy flow with a deadline wants one owner.

**Authorise first, capture after confirm**, so that failure at any point before the pivot never leaves the guest charged: an unused authorisation is voided or simply lapses. If you captured first, every lost race in J3 would need a refund, which takes days to reach the guest and costs fees.

**Request-to-book:** the same saga with a longer first stage. Hold the nights with status `AWAITING_HOST` and a 24-hour expiry (the nights must be held, or the host could accept something already sold). Host accepts: move to `PAYMENT_PENDING` and authorise (or authorise up front and re-authorise if it lapsed). Host declines or the timer fires: release. Only the TTL and one extra state differ.

Events for the outside world use the outbox (topic 01); the payment calls use idempotency keys and treat timeouts as unknown (topic 02).

#### J3. Hold expiry versus payment success

**What decides the winner:** both the callback handler and the sweeper call the same `BookingTransitionExecutor.apply` on the same booking row. Each does `UPDATE booking ... WHERE booking_id = ? AND version = ?`. The first to reach the row takes the row lock; the second waits, then matches zero rows, fails with an optimistic-lock error, is retried by `TransactionRetrier`, re-reads the row, and runs the state machine against the **new** state. No timestamps are compared between processes and no in-memory lock is involved.

**Both orderings:**
- **Confirm first:** booking is `CONFIRMED`, nights are `BOOKED`. The sweeper's `Expire` arrives at `ConfirmedState`, which treats it as a no-op.
- **Expire first:** booking is `EXPIRED`, nights are released, an event asks the worker to void the authorisation. The late `PaymentAuthorised` arrives at `ExpiredState`, which keeps the status and requests a void (already requested; the void is idempotent). The guest sees "your hold expired, you have not been charged".

Reduce how often the second case happens: the sweeper applies a 15-second grace period, and entering `PAYMENT_PENDING` extends the hold, so an expiry during an active payment is rare.

**Nights already held by someone else:** this happens through lazy expiry — the first booking's row still says `PAYMENT_PENDING`, but its nights were legitimately reclaimed after `hold_expires_at` passed. The confirm transaction's `markBooked` updates fewer rows than the stay has nights and throws `HoldLostException`; the whole confirm rolls back; the saga voids the authorisation and expires the booking (section 4.2). The second guest's hold is untouched. The row-count check in confirm is what makes lazy expiry safe; without it you would confirm a booking that owns no nights.

Never resolve this by evicting the second guest. The first guest's hold had expired; the rule was applied as published.

**[Staff] Unknown authorisation outcome near expiry:** a timeout means "unknown", not "failed" (topic 02). If you let the hold lapse and the authorisation did succeed, you have taken a guest's money hold for nothing and they have lost the dates. If you confirm, you may have an unpaid booking. So:
1. Do not expire on schedule. Extend the hold by a bounded amount (for example 2 minutes, up to a hard cap of perhaps 15 minutes past the original expiry) while the outcome is resolved. The booking stays `PAYMENT_PENDING`.
2. Resolve by querying the payment by its idempotency key, or by retrying the authorise with the **same** key, and by waiting for the webhook.
3. Authorised: confirm normally. Declined or not found: release.
4. Cap reached with the outcome still unknown: release the nights, mark the booking for reconciliation, and enqueue a void with the same payment reference so that if the authorisation turns out to exist it is cancelled.

The cost is inventory held a little longer for a small number of bookings, which is far cheaper than a support case.

#### J4. State pattern

Interface and concrete states are in section 2. The points to make (State versus Strategy in general is covered in topic 01, J5):

- One class per status; `on(booking, command, now)` returns the next status plus **follow-ups**, and never performs I/O. The executor applies the status change and the night changes in one transaction, and records remote follow-ups (void, capture) as events. The state machine is therefore a pure function and is tested as a table.
- Instant book and request-to-book share the states; request-to-book adds `AWAITING_HOST` and the `HostAccepted` / `HostDeclined` commands. No `if (instantBook)` branches inside states.

**Timed transitions.** Time does not change state by itself; a transition happens only when a **command** is processed. The sweeper turns "the deadline has passed" into an `Expire` command. The state re-checks the deadline against the current row (`now >= holdExpiresAt`), because the hold may have been extended between the sweeper's query and the command. This keeps one code path for user-driven and time-driven changes, and makes the sweeper safe to run late, twice, or on twelve pods. Readers that need the truth before the sweeper runs apply the same rule lazily: a `HELD` night with an expired `hold_expires_at` is treated as available.

**Late and duplicate commands:**
- `PaymentAuthorised` on `EXPIRED`: status unchanged, follow-up `VOID_AUTHORISATION`. This is the one place where a terminal state still has work to do, because money is involved.
- Duplicate `PaymentAuthorised` on `CONFIRMED`: no-op, acknowledged with success so the payments service stops redelivering.
- `Expire` on `CONFIRMED`: no-op.
- `HostAccepted` on `EXPIRED`: rejected with a conflict; the host is told the request lapsed.

#### J5. Retrying serialization failures

**Defects in the code:**

1. **Wrong exception.** A PostgreSQL serialization failure is SQLSTATE `40001`. It is not an `OptimisticLockingFailureException` (that is for version-column conflicts), so the retry never fires.
2. **Retry inside the transaction.** `@Retryable` and `@Transactional` sit on the same method, and which advice wraps which is a matter of configured ordering that nobody set. If the transaction is outermost, each "retry" re-runs the body inside the same, already failed transaction.
3. **Recursing with `return hold(r)`.** It is a self-invocation (no proxy, no new transaction — topic 01, J2), and after any error PostgreSQL has aborted the transaction: every further statement fails with `25P02 current transaction is aborted` until rollback. The recursive call cannot succeed.
4. **Swallowing the exception** and continuing in a doomed transaction, which also hides the failure from any outer retry.
5. **The failure often arrives at commit**, after the method body has returned. No `try/catch` inside the method can see it. Flushing earlier does not help: under SSI the conflict may only be detected when this or another transaction commits.
6. **A side effect inside the retried block.** The email is sent before the outcome is known; it goes out for attempts that roll back, and once per retry.
7. **No backoff or jitter.** Contenders that failed together retry together and collide again.
8. **Trusting reads from a failed attempt.** Any decision based on data read in a transaction that later fails serialization is void, including "dates unavailable". The retry must re-execute the reads, and results may only be acted on after a successful commit.
9. `DataAccessException` is far too broad: it would retry constraint violations and syntax errors.

**Correct shape** (section 4.3):
- The retry loop lives **outside** the transactional proxy and re-invokes it, so each attempt is a complete new transaction: begin, all reads, all writes, commit.
- Retry on SQLSTATE `40001` (serialization failure) and `40P01` (deadlock victim), found by walking the cause chain. Do not retry `23P01`/`23505` (a real conflict: tell the user) or `55P03` (lock timeout: return busy).
- The retried block contains only database work. Emails, payment calls, and Kafka publishes happen after commit, driven by the outbox.
- Three or four attempts with jittered exponential backoff, then surface `BUSY_RETRY`.
- The request is idempotent (idempotency key), so a client retry after an ambiguous failure is also safe.
- Monitor the retry rate and the retry-exhausted rate per endpoint. A healthy system retries well under 1% of transactions.

#### J6. Expiry sweeper

**Avoiding duplicate work:** `SELECT ... FOR UPDATE SKIP LOCKED` lets each pod pick a different batch while the picking transaction is open, and a jittered schedule spreads the pods. This only saves effort. The **safety** comes from the transition itself: `Expire` goes through the state machine and a versioned conditional update, so if two pods (or a pod and a payment callback) act on the same booking, one applies and the other becomes a no-op. A design that is only correct when a single sweeper runs (a leader lock, a `@Scheduled` on one pod) will fail the day the lock holder pauses and a second one starts.

**The void call:** not in the sweeper's transaction (J1). The expire transaction releases the nights and writes a `BookingExpired` event with a `VOID_AUTHORISATION` follow-up to the outbox. A worker consumes it and calls the payments service with idempotency key `booking-<id>-void`, retrying until it succeeds. A void that is minutes late is harmless; the authorisation would lapse by itself in days.

**Sweeper down for an hour:**
- **Booking correctness: unaffected.** The claim predicate treats `HELD` nights with a past `hold_expires_at` as available, so the next guest takes them on time.
- **Side effects delayed:** booking rows stay `HELD`/`PAYMENT_PENDING` (confusing in "my trips"), `BookingExpired` events are not emitted, so the search index and cached calendars keep showing the nights as taken, and voids are late. Guests searching see less inventory than exists; guests who go straight to the listing page can book.
- Alert on the age of the oldest overdue hold (`now() - min(hold_expires_at)` over the partial index), not on whether the job ran.

Readers of the calendar should apply the same lazy rule so the listing page does not depend on the sweeper either.

### Database, transactions, and Kafka

#### K1. The classic double-booking

```
Session A                                   Session B
BEGIN;                                      BEGIN;
SELECT count(*) ... overlap  -> 0
                                            SELECT count(*) ... overlap  -> 0
INSERT (42, 12-20, 12-24, 'HELD');
                                            INSERT (42, 12-21, 12-23, 'HELD');
COMMIT;                                     COMMIT;
```

Both commit. Each decided from a state in which the other's row did not yet exist, and the two inserts touch different rows, so nothing conflicts at the row level.

**PostgreSQL `REPEATABLE READ`:** does not fix it. That level is snapshot isolation: each transaction sees a consistent snapshot from its start and is aborted only on a **write-write** conflict on the same row. Here the writes are to different (new) rows, so both commit. PostgreSQL's `REPEATABLE READ` is stronger than the SQL standard requires (no phantoms within a transaction's own reads) and still permits this.

**MySQL/InnoDB `REPEATABLE READ`:** with a plain `SELECT`, it does not fix it either. A plain `SELECT` is a non-locking consistent read from the snapshot; both see zero and both insert. It only changes if the read is a locking read (K3).

**The anomaly:** **write skew** (here in its phantom-based form): two transactions read overlapping data, make disjoint writes based on what they read, and together violate a constraint that each would have preserved alone. It is prevented only by true serializability, by materialising the conflict into a row both must write, or by a database constraint.

#### K2. Isolation levels

| Engine / level | Non-repeatable read | Phantom | Lost update | Write skew |
|---|---|---|---|---|
| PostgreSQL `READ COMMITTED` (default) | Possible | Possible | Possible for read-modify-write in the application; a single `UPDATE ... SET x = x - 1` is safe | Possible |
| PostgreSQL `REPEATABLE READ` (snapshot isolation) | No | No | Prevented: the second writer is aborted with `40001` | **Possible** |
| PostgreSQL `SERIALIZABLE` (SSI) | No | No | No | No (one transaction is aborted with `40001`) |
| InnoDB `READ COMMITTED` | Possible | Possible | Possible | Possible |
| InnoDB `REPEATABLE READ` (default) | No for snapshot reads | No for snapshot reads; locking reads take next-key locks that block inserts into the scanned range | **Possible** with plain reads: InnoDB does not detect it, the later write silently wins | Possible with plain reads |
| InnoDB `SERIALIZABLE` | No | No | No | No (by blocking; deadlocks instead of aborts) |

PostgreSQL never allows dirty reads; `READ UNCOMMITTED` behaves as `READ COMMITTED`.

**Mechanical difference between the two `SERIALIZABLE` implementations:**

- **PostgreSQL: optimistic (Serializable Snapshot Isolation).** Transactions run on snapshots and never block each other for reads. The engine records what each transaction read using predicate locks (`SIReadLock`, which block nothing) and tracks read-write dependencies between concurrent transactions. When it finds a dependency pattern that could produce a non-serializable result, it aborts one transaction with SQLSTATE `40001`, "could not serialize access due to read/write dependencies among transactions". The application must retry.
- **InnoDB: pessimistic (two-phase locking).** With autocommit off, every plain `SELECT` is implicitly `SELECT ... FOR SHARE`, taking shared next-key locks on the scanned index ranges. Conflicting writers block. Two transactions that both read a range and then both write into it deadlock; InnoDB kills one with error 1213 (which also carries SQLSTATE `40001`), or a waiter gives up with error 1205, lock wait timeout. The application must still retry.

Same guarantee, opposite cost profile: PostgreSQL trades blocking for aborted work; InnoDB trades aborts for blocking and deadlocks.

#### K3. Locking nothing

**PostgreSQL:** `SELECT ... FOR UPDATE` locks the **rows returned**. The overlap query returns no rows when the dates are free, so nothing is locked. PostgreSQL has no gap or range locks outside `SERIALIZABLE`. Both sessions proceed to insert. The lock only "works" in the case where it is not needed (a conflicting row already exists).

**InnoDB:** a locking read takes **next-key locks**: record locks plus locks on the gaps between index entries across the scanned range, even if no rows match. Those block other transactions' inserts into the gap, so the phantom cannot appear. But gap locks do not conflict with each other: both sessions acquire the same gap lock, then each tries to insert, each insert waits for the other's gap lock, and that is a deadlock. InnoDB detects it and rolls one back. Correct, with a deadlock per collision; the amount locked also depends on the index used, and a poor index can lock a large part of the table.

**What to lock on PostgreSQL that does exist:**
- **Per-night rows** (the chosen design). Pre-materialised rows give every contender the same concrete rows to lock, in the same order.
- **The parent row:** `SELECT ... FROM listing WHERE listing_id = ? FOR UPDATE`. Simple and correct; serialises all bookings of a listing regardless of dates, which is acceptable at this write rate as long as the transaction is short.
- **An advisory lock:** `pg_advisory_xact_lock(listing_id)`. No row needed, released at transaction end. Works, but it is a convention that every code path must remember, not something the schema enforces.
- **A constraint** (K5), which needs no application discipline at all.

#### K4. Running `SERIALIZABLE` in production

**How it detects conflicts:** see K2. Reads register predicate locks at tuple, page, or relation granularity, depending on how the data was accessed. Writes by concurrent transactions that would have changed what another transaction read create read-write dependencies. A transaction with both an incoming and an outgoing dependency of this kind is the pivot of a potential anomaly; one of the transactions involved is aborted. Detection is conservative, so some aborts are false positives.

**Operational rules:**
1. **Every transaction that touches the data must be `SERIALIZABLE`.** A single `READ COMMITTED` writer is invisible to the dependency tracking and can break the invariant. Make it the default for the database or role, not a per-method annotation someone can forget.
2. **Every transaction must be retryable as a whole**, with no external side effects inside (J5). Assume any statement, and the commit, can fail with `40001`.
3. **Keep transactions short and make reads index-driven.** Predicate locks follow the access path: an index scan locks the pages or tuples it touched; a sequential scan takes a relation-level predicate lock, which conflicts with every concurrent write to the table.
4. **Do not act on results until commit succeeds.** For long read-only reports, use `SERIALIZABLE READ ONLY DEFERRABLE`, which waits for a safe snapshot and then cannot abort or cause aborts.

Also: size `max_pred_locks_per_transaction` so fine-grained locks are not promoted to coarser ones for lack of memory, and remember that hot standbys cannot run `SERIALIZABLE` transactions, so replica reads run at a weaker level.

**The dropped index:** the overlap query switched from an index scan on `(listing_id, ...)` to a sequential scan. Each transaction now holds a relation-level predicate lock on `reservation`, so **any** insert by a concurrent transaction, for any listing, creates a dependency. Unrelated bookings abort each other. Same traffic, 40% failures. Lock promotion from running out of predicate-lock memory has the same signature. Check the plan and `pg_locks` for `SIReadLock` rows with relation granularity.

**When to use which:**
- If the invariant can be expressed as a **constraint** (unique, exclusion, foreign key, check) or as a conditional write on rows that exist, use that. It holds at every isolation level, for every code path, including the ad-hoc script someone runs at 2 a.m.
- Use `SERIALIZABLE` for invariants that span rows in ways constraints cannot express (for example "a host may have at most N active reservations across listings", or multi-table business rules), on workloads with low contention, in a codebase that already retries.
- Do not use it as a substitute for understanding the conflict. It converts contention into retries; on a hot key it performs worse than a plain row lock (A3).

#### K5. Making double-booking unrepresentable

**(a) Range exclusion constraint**

```sql
CREATE EXTENSION IF NOT EXISTS btree_gist;        -- lets a GiST index combine "=" on a scalar with "&&" on a range

CREATE TABLE reservation (
    reservation_id  BIGINT      PRIMARY KEY,
    listing_id      BIGINT      NOT NULL,
    stay            DATERANGE   NOT NULL,          -- '[2026-12-20,2026-12-24)'
    status          VARCHAR(20) NOT NULL,
    hold_expires_at TIMESTAMPTZ,
    CONSTRAINT reservation_no_overlap
        EXCLUDE USING gist (listing_id WITH =, stay WITH &&)
        WHERE (status IN ('HELD', 'PAYMENT_PENDING', 'AWAITING_HOST', 'CONFIRMED'))
);
```

- **Back-to-back stays:** `daterange` is canonically half-open, `[check_in, check_out)`. `[20,24)` and `[24,27)` do not overlap, so they are allowed. Using closed ranges is the classic bug.
- **Conflict signal:** the insert (or a status update back into the active set) fails with SQLSTATE `23P01`, exclusion violation. A conflicting insert waits for the other transaction to finish first, then fails or succeeds. Map it to `DATES_UNAVAILABLE`; do not retry.
- **Expired holds:** the partial predicate cannot reference `now()` (index predicates must be immutable), so an expired hold keeps blocking until its row's status changes. Either the sweeper becomes part of availability (bad), or the hold path first expires overdue holds for the listing in the same transaction (`UPDATE ... SET status='EXPIRED' WHERE listing_id=? AND status='HELD' AND hold_expires_at < now()`) and then inserts.
- **Deadlocks:** two transactions each inserting several ranges for the same listing in different orders can deadlock; a single insert per booking avoids it.
- **Costs:** PostgreSQL-specific; GiST inserts are slower than B-tree; nothing per-night to hang price on. Recent PostgreSQL versions also offer temporal keys (`WITHOUT OVERLAPS`), which are built on the same machinery.

**(b) One row per listing-night** (DDL in section 2)

- **Back-to-back stays:** fall out naturally: a stay occupies the nights `check_in .. check_out - 1`.
- **Conflict signal:** the conditional `UPDATE` affects fewer rows than the stay has nights, or the check under lock finds a night taken. No exception path. (In the variant where a booking **inserts** night rows, the signal is a unique violation, `23505`.)
- **Expired holds:** handled lazily in the predicate, because `now()` is fine in a query (`state='HELD' AND hold_expires_at < now()` counts as available).
- **Deadlocks:** two transactions updating overlapping ranges in different row orders. Prevented by locking in date order first (`ORDER BY night FOR UPDATE`); `40P01` is retried as a backstop.
- **Costs:** N rows touched per booking (4 on average); 5.84 billion rows to store and roll forward (A5).

**Choice: (b).** The per-night rows are needed regardless for price, minimum stay, host blocks, and feed blocks, so the calendar already exists; one structure then serves availability, locking, and pricing. It handles expiry without a sweeper dependency, works on any engine, and the per-night state makes external blocks and conflicts easy to express. If the domain had no per-night attributes (meeting rooms, equipment hire, arbitrary time ranges where per-slot rows would be absurd), (a) is the better answer; say that, so the choice reads as a trade-off and not a habit.

Either way, the principle is the same: the database rejects the bad state, and application-level checks exist only to produce a friendly error.

#### K6. Index design

**"Is listing L free for [check_in, check_out)?"**
```sql
SELECT night FROM calendar_night
 WHERE listing_id = :l AND night >= :in AND night < :out
   AND NOT (state = 'AVAILABLE' OR (state = 'HELD' AND hold_expires_at < now()));
```
Primary key `(listing_id, night)`: a range scan of N adjacent entries with partition pruning on `night`. Zero rows back (and N rows existing) means free. No extra index. If this must be index-only on replicas, add `INCLUDE (state, hold_expires_at)` via a covering unique index; usually unnecessary because the heap rows are adjacent and hot.

**"Which of these 200 candidates are free?"**
```sql
SELECT listing_id FROM calendar_night
 WHERE listing_id = ANY(:ids) AND night >= :in AND night < :out
 GROUP BY listing_id
HAVING count(*) FILTER (WHERE state = 'AVAILABLE' OR (state = 'HELD' AND hold_expires_at < now())) = :nights;
```
Same primary key: 200 short range scans. An index led by `night` would be wrong here: it would visit every listing for those nights. Candidates on different shards are grouped per shard by the caller.

**"Find expired holds."** The partial index `ix_booking_expiring (hold_expires_at) WHERE status IN (...)`. It contains only live holds (thousands of entries, not hundreds of millions), stays in memory, and costs nothing for the 99% of rows in terminal states. A full index on `(status, hold_expires_at)` would be mostly dead weight and would be updated on every status change.

**Overlap on two columns.** Overlap is `check_in < :out AND check_out > :in`: two range predicates on two different columns. A B-tree can use a range on only one column after the equality prefix. With `(listing_id, check_in, check_out)`, the scan covers every entry with `check_in < :out` (all history for the listing) and filters `check_out`. Options:
- `(listing_id, check_out)` partial on active statuses: the range `check_out > :in` skips all past stays and leaves a handful of future ones to filter. Good enough per listing, because a listing has few active reservations.
- A GiST index on `(listing_id, daterange(check_in, check_out))`, which answers `&&` natively. Necessary when a single key has many ranges.
Know both, and that the simple one is fine at this cardinality.

**Geo search with dates.** It is a different shape of problem: a spatial filter, dozens of attribute filters, ranking, and a date-range predicate, at 15,000/s, across all shards. The booking database is sharded by listing and indexed for point lookups; every search would be a scatter-gather. The search tier holds a denormalised document per listing with an availability bitmap and answers the date filter as a bitwise check, fed by `booking.events`. The booking database only confirms the final choice (A2).

#### K7. Out-of-order calendar sync

**How the two results get applied in the wrong order:**
1. **Overlapping fetches.** The slow 10:00 fetch is still in flight when the scheduler starts the 10:05 one; the older result is produced to Kafka last.
2. **Different fetcher instances** produce to the topic at different times; whichever sends later is later in the partition, regardless of what it fetched.
3. **Different partitions.** If the key is not the feed or listing (or the partition count changed), there is no order between them at all.
4. **Consumer retries.** The 10:00 event failed once (database timeout), went to a retry topic, and was redelivered after 10:05 was applied (topic 01, K3).
5. **Rebalance redelivery.** A consumer that lost the partition applies a buffered older event after the new owner applied the newer one.
6. **A webhook from a channel manager and a poll result** for the same listing travel different paths.
7. **A cache or CDN in front of the remote feed** serves an older body to the later request.

**Why not timestamps from the feed:** iCalendar `DTSTAMP` and `LAST-MODIFIED` are optional, are per event rather than per calendar, are generated by the remote system's clock, are frequently set to the time of export, and say nothing about deletions, which appear only as absence. Different sources have different clocks. They are data, not a version.

**The guard:**
- **Version:** a per-feed `fetch_seq`, assigned **by us when the fetch starts**: `UPDATE calendar_feed SET last_fetch_seq = last_fetch_seq + 1 ... RETURNING last_fetch_seq`.
- **Make the sequence mean something:** fetches for one feed must not overlap, or a fetch that started first could observe newer remote state than one that started second. A lease on the feed row (`fetch_lease_until`) gives single-flight per feed; the next fetch starts only after the previous one finished or its lease lapsed. With non-overlapping fetches, a higher sequence means a later observation.
- **Check at apply time, in the same transaction as the calendar change:** `UPDATE calendar_feed SET last_applied_seq = :seq WHERE feed_id = :id AND last_applied_seq < :seq`. Zero rows means the snapshot is stale or a duplicate: drop it. The row update also acts as a mutex between concurrent appliers of the same feed.
- **Why "latest wins" is enough:** each snapshot is the full state of the feed. Skipping an older one loses nothing (the same reasoning as event-carried state in topic 01, K4). For channel-manager webhooks that send deltas, require their sequence number per connection and park on a gap, or treat a delta as a trigger to pull a full snapshot.
- **Kafka key:** `listing_id`, so all feeds and webhooks for one listing are applied serially by one consumer, which keeps their calendar updates from deadlocking each other. The key gives throughput and locality; the sequence guard gives correctness.
- **Cut the volume:** conditional GET (`If-None-Match` / `If-Modified-Since`) and a body hash; an unchanged feed produces no event. That turns 1,700 fetches/s into about 33 events/s.

#### K8. [Staff] Feeds that lie

**Empty or truncated 200.** A naive "replace this feed's blocks with the snapshot" unblocks every externally blocked night. Those nights go on sale and get booked within minutes on popular listings: a mass cross-platform double-booking caused by someone else's outage. Guards:
- Validate completeness before producing an event: the body must end with `END:VCALENDAR`, parse without error, and match `Content-Length`. Otherwise mark the snapshot incomplete and never apply deletions from it.
- **Asymmetric trust:** apply new blocks immediately (a wrongly blocked night costs a sale); apply unblocks cautiously (a wrongly unblocked night costs a double-booking).
- A mass-unblock threshold (section 4.5): if a snapshot would release more than a set share of the feed's blocked nights, quarantine it and require a second consecutive fetch that agrees.
- Treat a feed that suddenly goes from many events to zero as an error state, alert the host, and keep the last known blocks until it recovers or the host confirms.
- Non-200 responses and timeouts change nothing; they only raise a staleness alert.

**Echo loop.** Our booking B is exported; the other platform imports it as a block and re-exports that block in its own feed; we import it as `FEED:17` blocking the same nights. While B is confirmed, the block cannot apply (the nights are `BOOKED`) and is recorded as a conflict. When the guest cancels B, the nights become `AVAILABLE`, and the next sync blocks them from the feed: the nights are now blocked by an echo of a booking that no longer exists. The other platform will only drop it after it re-imports our export, and if both sides poll each other the block can persist for a long time. Fixes:
- Put our own stable identifier in exported events (the UID, and a marker in the summary or description), and on import ignore any event whose UID or marker is ours.
- Many platforms rewrite UIDs, so also match heuristically: an imported block whose dates exactly equal a booking we exported for that listing is tagged as a suspected echo and is not applied, or is released when that booking is cancelled.
- Never export imported blocks back out to the feed they came from.

**External block over a confirmed native booking.** In our database the native booking wins: the applier may only block `AVAILABLE` nights and never touches `HELD` or `BOOKED` ones. It records a sync conflict and notifies the host immediately, because a real double-booking across platforms has probably already happened and only a human can decide which guest to rebook.

**The honest statement:** two platforms that each accept bookings and exchange state by polling have no shared lock, so they cannot guarantee exclusivity. The exposure window is the polling interval plus processing time on both sides. You can shrink it (push webhooks through channel-manager APIs instead of iCal polling, shorter poll intervals for listings with near-term availability, fetching the feed synchronously at hold time for high-risk listings, with a strict timeout) and you can make every occurrence visible and fast to resolve. Eliminating it would need the platforms to share a reservation protocol with a single authority per listing, which iCal is not. The platform's guarantee is "no double-booking originating within our system", and that guarantee is enforced by the schema.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Two bookings for the same nights, both committed | Check-then-insert; write skew under `READ COMMITTED` or snapshot isolation | Per-night rows with conditional claim, or a range exclusion constraint |
| `SELECT ... FOR UPDATE` did not prevent it on PostgreSQL | No matching rows means nothing is locked; no gap locks | Lock rows that exist (night rows, parent listing) or use a constraint |
| Deadlocks on MySQL after adding `FOR UPDATE` | Compatible gap locks, then conflicting inserts | Per-night unique rows, or lock a parent row first |
| Listing unbookable for seconds; `idle in transaction` sessions; bloat | Payment call inside the database transaction | Hold, authorise, confirm saga; no remote calls in a transaction |
| Guest charged with no booking | Remote charge succeeded, local commit failed | Authorise before confirm, capture after; void as compensation |
| Serialization failures never retried, or retried forever | Wrong exception type; retry inside the transaction; failure at commit | Retry the whole transaction from outside on SQLSTATE `40001` / `40P01`, with jitter |
| Serialization-failure rate jumps with no traffic change | Sequential scan or lock promotion gives relation-level predicate locks | Restore the index; check plans and `pg_locks` |
| Hold expired but payment succeeded | Timer and callback racing | Same conditional transition for both; loser voids; confirm verifies night ownership |
| Inventory stuck when the sweeper is down | Expiry implemented only as a batch job | Lazy expiry in the claim predicate; sweeper only for side effects |
| Externally blocked nights reappear as available | Older calendar snapshot applied after a newer one | Per-feed fetch sequence, single-flight fetches, conditional apply |
| All external blocks vanish at once | Empty or truncated feed treated as "no events" | Completeness checks, asymmetric unblock rules, quarantine threshold |
| Night stays blocked after a cancellation | Echo of our own exported booking | Tag and ignore our own events on import |
