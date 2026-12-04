# 35 — Solution: Lead Matching and Pro Budget Charging (Thumbtack)

Staff-level reference guide for `35-problem-lead-matching-budget.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The budget is a row per pro per week, and a charge is one short transaction: insert the lead (unique on pro and customer request), then `UPDATE ... SET spent = spent + price WHERE spent + price <= limit`. The database's row lock plus the re-evaluated predicate makes check and charge a single atomic step; zero rows affected means "no budget" and rolls the lead back. There is no reset job because a new week is simply a new row. Matching treats budget as advisory: it retrieves candidates from an index, enriches them with a bounded parallel fan-out in which every optional signal has a deadline and a fallback, runs an ordered filter chain that records why each candidate was dropped, and prices with a per-category strategy. The lead rows are the source of truth; the spent counter is a derived value that reconciliation checks.

---

## 1. High-level design

```
 Customer app                                   Pro app
     |  search / contact                           |  budget settings, "why not shown?"
     v                                             v
 +-----------------------------------------------------------+
 |                        API Gateway                        |
 +-----------+-------------------------------+---------------+
             | POST /v1/matches              | POST /v1/leads, refunds, budget
             v                               v
 +---------------------------+     +---------------------------+
 | Matching Service          |     | Lead Service              |
 | 1 retrieve candidates     |     | one local transaction:    |
 | 2 cheap filters           |     |  lead_charge (unique)     |
 | 3 parallel enrichment     |     |  budget_period (cond. upd)|
 |    (deadline + fallback)  |     |  outbox                   |
 | 4 remote-signal filters   |     +-------------+-------------+
 | 5 price (Strategy)        |                   |
 | 6 rank, write quotes      |                   v
 +--+------+------+------+---+     +---------------------------+
    |      |      |      |         | PostgreSQL (1 primary,    |
    v      v      v      v         | sync replica, no shards)  |
 Candidate Avail- Quality Redis    +-------------+-------------+
 index     ability score  budget                 | WAL -> CDC (see topic 01)
 (Open-    service svc    snapshots              v
 Search)                  + quotes   +---------------------------+
    ^                        ^       | Kafka: lead.events        |
    |                        |       | key = pro_id              |
    |   coarse has_budget    |       +--+----------+----------+--+
    +------------------------+----------+          |          |
          budget view updater (version-guarded)    v          v
                                              Pro notifi-  Invoicing,
                                              cations      analytics
```

### Write flow (customer contacts a pro)

1. `POST /v1/leads` with `requestId`, `proId`, `quoteId`.
2. Resolve the price from the quote written at match time (Redis, 24 h TTL). If it has expired, re-price with the same pricing strategy. No pricing service call is required on this path.
3. Compute the budget period: the Monday of the current week in the pro's time zone.
4. One transaction, typically 3–5 ms:
   - `INSERT INTO lead_charge ... ON CONFLICT (pro_id, request_id) DO NOTHING`. Zero rows: duplicate, return the existing lead.
   - Ensure the period row exists (`INSERT ... SELECT ... ON CONFLICT DO NOTHING`).
   - Conditional `UPDATE budget_period SET spent_minor = spent_minor + :price ... WHERE spent_minor + :price <= limit_minor`. Zero rows: throw, which rolls back the lead insert.
   - Insert the outbox row (`LeadCharged`, carrying the period, the new spent value and the row version).
5. Commit and respond. CDC publishes the event; the budget view updater refreshes Redis and, when the pro crosses the low-budget threshold, the index flag.

### Read flow (match)

1. Retrieve about 800 candidates by category and zip code from the index (pre-filtered on `active` and `has_budget`).
2. Run local filters (paused, blocked by this customer, category-specific requirements): 800 becomes about 300.
3. Enrich the survivors in parallel with batched calls: availability, budget snapshot, quality score. Each has its own cap and a fallback; the whole step is bounded by the request deadline.
4. Price each survivor with the category's pricing strategy (in-process, from cached rule tables).
5. Run the filters that need enrichment (availability, budget remaining at least the price, quality bar).
6. Rank, take the top 20, write quotes to Redis, return. The response lists any degraded signals.

---

## 2. Low-level design

### API contracts

```
POST /v1/matches
Body: { "requestId": 88120045, "customerId": 4411, "categoryId": 310, "zip": "94107",
        "answers": { "jobSize": "LARGE", "when": "THIS_WEEK" } }
200:  { "matchId": "m_7f3a", "pros": [ { "proId": 5512, "rank": 1, "quoteId": "q_91ab" }, ... ],
        "degraded": ["availability"] }

POST /v1/leads
Body: { "requestId": 88120045, "proId": 5512, "quoteId": "q_91ab" }
201:  { "leadId": "<uuid>", "status": "CHARGED", "priceMinor": 1800, "currency": "USD" }
200:  { ...same body... }                      # duplicate of an existing lead
409:  { "code": "BUDGET_EXHAUSTED" }           # or a comped lead, per policy (A5)

POST /v1/leads/{leadId}/refunds
Body: { "refundId": "<uuid>", "amountMinor": 1800, "reason": "WRONG_CATEGORY" }
200:  { "leadId": "...", "refundedMinor": 1800, "status": "REFUNDED" }
422:  { "code": "REFUND_EXCEEDS_CHARGE" }

PUT /v1/pros/{proId}/budget
Body: { "weeklyLimitMinor": 20000 }
200:  { "weeklyLimitMinor": 20000, "currentPeriod": "2026-11-30", "spentMinor": 12000 }

GET /v1/pros/{proId}/match-decisions?requestId=88120045
200:  { "shown": false, "rejectedBy": "BudgetFilter", "reason": "remaining 900 < price 1800" }
```

Event on `lead.events` (key = `pro_id`):

```json
{ "eventId": "uuid", "type": "LeadCharged", "proId": 5512, "leadId": "uuid",
  "periodStart": "2026-11-30", "budgetVersion": 17,
  "limitMinor": 20000, "spentMinor": 13800, "priceMinor": 1800 }
```

Every budget-affecting event carries the period, the row version, and the **absolute** limit and spent values (K6).

### Schemas (PostgreSQL)

```sql
-- Standing configuration: the default for every future week.
CREATE TABLE pro_budget (
    pro_id              BIGINT      PRIMARY KEY,
    weekly_limit_minor  BIGINT      NOT NULL CHECK (weekly_limit_minor >= 0),
    currency            CHAR(3)     NOT NULL,
    time_zone           VARCHAR(40) NOT NULL,            -- IANA id, e.g. 'America/New_York'
    paused              BOOLEAN     NOT NULL DEFAULT false,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per pro per week. No reset job: a new week is a new row.
CREATE TABLE budget_period (
    pro_id        BIGINT      NOT NULL,
    period_start  DATE        NOT NULL,                  -- Monday, in the pro's time zone
    limit_minor   BIGINT      NOT NULL CHECK (limit_minor >= 0),
    spent_minor   BIGINT      NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    version       INT         NOT NULL DEFAULT 0,        -- event ordering within the period
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (pro_id, period_start)
);
-- Deliberately no CHECK (spent_minor <= limit_minor): a pro may lower the limit below what is spent.

-- The ledger. One row per charged lead; source of truth for money.
CREATE TABLE lead_charge (
    lead_id          UUID        PRIMARY KEY,
    pro_id           BIGINT      NOT NULL,
    request_id       BIGINT      NOT NULL,
    period_start     DATE        NOT NULL,               -- the week this was charged to
    price_minor      BIGINT      NOT NULL CHECK (price_minor >= 0),
    refunded_minor   BIGINT      NOT NULL DEFAULT 0,
    currency         CHAR(3)     NOT NULL,
    pricing_version  VARCHAR(24) NOT NULL,
    status           VARCHAR(20) NOT NULL,               -- CHARGED | PARTIALLY_REFUNDED | REFUNDED
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_lead_pro_request UNIQUE (pro_id, request_id),
    CONSTRAINT ck_lead_refund CHECK (refunded_minor BETWEEN 0 AND price_minor)
);
-- Pro's lead list for a week, and reconciliation (K8), answered from the index alone.
CREATE INDEX ix_lead_pro_period ON lead_charge (pro_id, period_start)
    INCLUDE (price_minor, refunded_minor);

CREATE TABLE lead_refund (
    refund_id     UUID        PRIMARY KEY,               -- idempotency of the refund request
    lead_id       UUID        NOT NULL REFERENCES lead_charge (lead_id),
    amount_minor  BIGINT      NOT NULL CHECK (amount_minor > 0),
    reason        VARCHAR(40) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_refund_lead ON lead_refund (lead_id);

-- outbox: same shape as topic 01.
```

Redis:
- `budget:{proId}` → hash `{periodStart, version, limitMinor, spentMinor}`, written only if the incoming `(periodStart, version)` is newer.
- `quote:{quoteId}` → `{proId, requestId, priceMinor, pricingVersion}`, TTL 24 h.

Candidate index (OpenSearch): one document per pro with `categories` (keyword), `service_zips` (keyword), `active`, `has_budget` (coarse flag with hysteresis, K5), and ranking features.

### Key classes: Chain of Responsibility and Strategy

```java
/** One eligibility rule. Works on the whole candidate set so it can use ONE batched lookup, never a call per candidate. */
public interface MatchFilter {
    String name();
    /** Removes ineligible candidates from the set, recording the reason for each. */
    void apply(MatchContext ctx, CandidateSet candidates);
}

public final class CandidateSet {
    private final Map<Long, Candidate> live = new LinkedHashMap<>();
    private final List<Rejection> rejections = new ArrayList<>();

    public Collection<Candidate> live() { return live.values(); }
    public boolean isEmpty() { return live.isEmpty(); }

    public void rejectIf(String filter, Predicate<Candidate> ineligible, Function<Candidate, String> reason) {
        for (Iterator<Candidate> it = live.values().iterator(); it.hasNext(); ) {
            Candidate c = it.next();
            if (ineligible.test(c)) {
                rejections.add(new Rejection(c.proId(), filter, reason.apply(c)));
                it.remove();
            }
        }
    }
    public List<Rejection> rejections() { return rejections; }
}

@Component
@Order(40)
final class BudgetFilter implements MatchFilter {
    @Override public String name() { return "BudgetFilter"; }

    @Override
    public void apply(MatchContext ctx, CandidateSet candidates) {
        Map<Long, BudgetSnapshot> budgets = ctx.enrichment().budgets();   // empty map if the signal was degraded
        candidates.rejectIf(name(),
            c -> {
                BudgetSnapshot b = budgets.get(c.proId());
                return b != null && b.remainingMinor() < c.priceMinor();  // unknown => keep; charge time decides
            },
            c -> "remaining " + budgets.get(c.proId()).remainingMinor() + " < price " + c.priceMinor());
    }
}

/** The chain: ordered links, stops early when nothing is left or the deadline has passed. */
@Component
public class MatchFilterChain {
    private final List<MatchFilter> filters;                  // Spring injects in @Order order

    public MatchFilterChain(List<MatchFilter> filters) { this.filters = List.copyOf(filters); }

    public void run(MatchContext ctx, CandidateSet candidates) {
        for (MatchFilter f : filters) {
            if (candidates.isEmpty() || ctx.deadline().expired()) return;
            f.apply(ctx, candidates);
        }
    }
}

/** Strategy: exactly one pricing algorithm applies per category; it returns a value, it does not veto. */
public interface LeadPricingStrategy {
    String version();
    long priceMinor(MatchContext ctx, Candidate candidate);
}

@Component
public class PricingStrategies {
    private final Map<PricingModel, LeadPricingStrategy> byModel;   // FLAT, JOB_SIZE, DEMAND_ADJUSTED
    private final CategoryPricingConfig config;                     // in-process, refreshed in the background

    public PricingStrategies(Map<PricingModel, LeadPricingStrategy> byModel, CategoryPricingConfig config) {
        this.byModel = Map.copyOf(byModel);
        this.config = config;
    }
    public LeadPricingStrategy forCategory(int categoryId) {
        return byModel.get(config.modelFor(categoryId));
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Budget ledger | PostgreSQL, single primary with a synchronous replica, unsharded | Row-level atomic conditional update; unique constraints; the whole charge in one local transaction. At 10 charges/s peak there is nothing to shard | **Redis counters as the ledger** (`DECRBY` in Lua is atomic): asynchronous replication loses acknowledged charges on failover, and there is no transactional link to the lead row. **DynamoDB conditional writes**: workable (`ConditionExpression` on spent), but lead + budget + outbox atomically needs a multi-item transaction and you lose ad-hoc reconciliation SQL. **Sharded anything**: cost without a problem |
| Overspend control | Conditional `UPDATE` with relative arithmetic | Check and charge are one statement under one row lock | **Read, check, write in Java**: the J1 bug. **`@Version`**: correct but turns per-pro bursts into retry storms. **`SELECT FOR UPDATE`**: correct, one more round trip holding the lock (hot rows: topic 03). **Distributed lock**: a second system with expiry-during-pause failure modes guarding a row the database already locks |
| Weekly reset | Period-keyed rows, created lazily | No job, no mass update, per-pro time zones for free, history preserved | **Cron `UPDATE spent = 0`**: J5 |
| Candidate retrieval | OpenSearch: term filters on category and zip, coarse `has_budget` flag | 300K documents, selective filters, ranking features alongside | **PostgreSQL + GIN/PostGIS**: fine at this size, but couples read fan-out to the ledger database. **In-process inverted index (bitmaps per category and zip)**: the fastest option and a reasonable later step; costs a rebuild/refresh pipeline in every pod |
| Budget view for matching | Redis hash per pro, version-guarded writes from events | Batched sub-millisecond reads for 300 candidates without touching the ledger | **Read the ledger at match time**: 2,000 searches/s x 300 pros of read load on the money database for an advisory check. **Exact remaining in the search index**: a reindex per charge |
| Fan-out | Virtual-thread executor, `CompletableFuture` with per-signal timeout and fallback, semaphore bulkhead per dependency | Bounded latency; one slow dependency cannot take the others down | **Common pool, no timeouts**: J2. **`StructuredTaskScope`**: the right shape, but a preview API in JDK 21 that has changed in later releases; adopt when final on your JDK |
| Events | Outbox + CDC to Kafka, key `pro_id` (topic 01) | Budget view, notifications, invoicing without dual writes | Direct publish after commit: lost events |
| Money | `long` minor units plus currency code | Exact, cheap, comparable | `double` (rounding), `BigDecimal` everywhere (scale-sensitive `equals`, allocation); `BigDecimal` only at pricing-rule boundaries |

---

## 4. Production code and configuration

### 4.1 Charging: idempotent insert, then atomic conditional update

```java
@Service
public class LeadService {                                   // NOT transactional
    private final QuoteStore quotes;
    private final BudgetPeriods periods;
    private final LeadChargeTx tx;                           // separate bean: call crosses the proxy (topic 01, J2)

    public ChargeResult contact(ContactCommand cmd) {
        Quote quote = quotes.resolve(cmd);                   // Redis, or re-price; no DB connection held
        LocalDate period = periods.currentFor(cmd.proId());  // Monday in the pro's zone (cached zone lookup)
        try {
            return tx.charge(cmd, quote, period);
        } catch (BudgetExhaustedException e) {
            return ChargeResult.budgetExhausted(cmd.proId()); // policy hook: reject or comp (A5)
        }
    }
}

@Component
class LeadChargeTx {
    private final JdbcClient jdbc;
    private final OutboxWriter outbox;

    @Transactional(timeout = 2)
    public ChargeResult charge(ContactCommand cmd, Quote quote, LocalDate period) {
        UUID leadId = UUID.randomUUID();

        // 1. Idempotency first. A concurrent identical request blocks here on the unique index until
        //    the other transaction ends: committed => 0 rows; rolled back => this insert proceeds.
        int inserted = jdbc.sql("""
                INSERT INTO lead_charge
                       (lead_id, pro_id, request_id, period_start, price_minor, currency, pricing_version, status)
                VALUES (:leadId, :proId, :requestId, :period, :price, :currency, :pricingVersion, 'CHARGED')
                ON CONFLICT (pro_id, request_id) DO NOTHING
                """)
            .param("leadId", leadId).param("proId", cmd.proId()).param("requestId", cmd.requestId())
            .param("period", period).param("price", quote.priceMinor())
            .param("currency", quote.currency()).param("pricingVersion", quote.pricingVersion())
            .update();
        if (inserted == 0) {
            return ChargeResult.duplicate(findExisting(cmd.proId(), cmd.requestId()));
        }

        // 2. Make sure this week's row exists. Concurrent first charges: one inserts, the others no-op.
        jdbc.sql("""
                INSERT INTO budget_period (pro_id, period_start, limit_minor)
                SELECT pb.pro_id, :period, pb.weekly_limit_minor
                  FROM pro_budget pb
                 WHERE pb.pro_id = :proId
                ON CONFLICT (pro_id, period_start) DO NOTHING
                """)
            .param("proId", cmd.proId()).param("period", period)
            .update();

        // 3. Check and charge in ONE statement. The row lock serializes concurrent charges; the second
        //    one re-evaluates the predicate against the committed row.
        Optional<BudgetState> state = jdbc.sql("""
                UPDATE budget_period
                   SET spent_minor = spent_minor + :price,
                       version     = version + 1,
                       updated_at  = now()
                 WHERE pro_id = :proId
                   AND period_start = :period
                   AND spent_minor + :price <= limit_minor
                RETURNING version, limit_minor, spent_minor
                """)
            .param("proId", cmd.proId()).param("period", period).param("price", quote.priceMinor())
            .query((rs, n) -> new BudgetState(rs.getInt(1), rs.getLong(2), rs.getLong(3)))
            .optional();
        if (state.isEmpty()) {
            throw new BudgetExhaustedException(cmd.proId());   // RuntimeException: rolls back step 1 as well
        }

        // 4. Event in the same transaction.
        outbox.leadCharged(cmd.proId(), leadId, period, quote.priceMinor(), state.get());
        return ChargeResult.charged(leadId, quote.priceMinor());
    }

    private LeadView findExisting(long proId, long requestId) {
        return jdbc.sql("""
                SELECT lead_id, price_minor, currency, status
                  FROM lead_charge WHERE pro_id = :proId AND request_id = :requestId
                """)
            .param("proId", proId).param("requestId", requestId)
            .query((rs, n) -> new LeadView(rs.getObject(1, UUID.class), rs.getLong(2), rs.getString(3), rs.getString(4)))
            .single();
    }
}
```

`JdbcClient` needs Spring Framework 6.1 or later; `NamedParameterJdbcTemplate` works the same way on older versions. Explicit SQL is deliberate here: rows-affected is the business answer, and there is no entity whose in-memory copy can go stale (J6).

### 4.2 Refund: idempotent, bounded, credited to the original week

```java
@Component
class LeadRefundTx {
    private final JdbcClient jdbc;
    private final OutboxWriter outbox;

    @Transactional(timeout = 2)
    public RefundResult refund(RefundCommand cmd) {
        int inserted = jdbc.sql("""
                INSERT INTO lead_refund (refund_id, lead_id, amount_minor, reason)
                VALUES (:refundId, :leadId, :amount, :reason)
                ON CONFLICT (refund_id) DO NOTHING
                """)
            .param("refundId", cmd.refundId()).param("leadId", cmd.leadId())
            .param("amount", cmd.amountMinor()).param("reason", cmd.reason())
            .update();
        if (inserted == 0) return RefundResult.duplicate(cmd.refundId());

        // Bounded by the lead price in the predicate; concurrent partial refunds serialize on this row.
        Optional<ChargedTo> lead = jdbc.sql("""
                UPDATE lead_charge
                   SET refunded_minor = refunded_minor + :amount,
                       status = CASE WHEN refunded_minor + :amount = price_minor
                                     THEN 'REFUNDED' ELSE 'PARTIALLY_REFUNDED' END
                 WHERE lead_id = :leadId
                   AND refunded_minor + :amount <= price_minor
                RETURNING pro_id, period_start
                """)
            .param("leadId", cmd.leadId()).param("amount", cmd.amountMinor())
            .query((rs, n) -> new ChargedTo(rs.getLong(1), rs.getObject(2, LocalDate.class)))
            .optional();
        if (lead.isEmpty()) throw new RefundExceedsChargeException(cmd.leadId());   // rolls back the refund row

        // Credit the week the lead was charged to, which may not be the current week.
        BudgetState state = jdbc.sql("""
                UPDATE budget_period
                   SET spent_minor = spent_minor - :amount, version = version + 1, updated_at = now()
                 WHERE pro_id = :proId AND period_start = :period
                RETURNING version, limit_minor, spent_minor
                """)
            .param("proId", lead.get().proId()).param("period", lead.get().periodStart())
            .param("amount", cmd.amountMinor())
            .query((rs, n) -> new BudgetState(rs.getInt(1), rs.getLong(2), rs.getLong(3)))
            .single();

        outbox.leadRefunded(lead.get(), cmd, state);
        return RefundResult.refunded(cmd.refundId());
    }
}
```

### 4.3 Budget period: no clock-driven job

```java
@Component
public class BudgetPeriods {
    private final Clock clock;
    private final ProZoneCache zones;                          // pro_id -> ZoneId, small in-process cache

    public LocalDate currentFor(long proId) {
        ZoneId zone = zones.zoneOf(proId);
        return LocalDate.now(clock.withZone(zone))
                        .with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
    }
}
```

### 4.4 Enrichment fan-out: every signal bounded, every optional signal has a fallback

```java
public record Deadline(long atNanos) {
    public static Deadline in(Duration d) { return new Deadline(System.nanoTime() + d.toNanos()); }
    public Duration remaining() { return Duration.ofNanos(Math.max(0, atNanos - System.nanoTime())); }
    public boolean expired() { return System.nanoTime() - atNanos >= 0; }
}

@Component
public class MatchEnricher {
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    private final AvailabilityClient availabilityClient;
    private final BudgetSnapshots budgetSnapshots;             // Redis, batched
    private final QualityClient qualityClient;
    private final Semaphore availabilityPermits = new Semaphore(64);   // bulkhead: virtual threads are unbounded
    private final MeterRegistry meters;

    public Enrichment enrich(MatchContext ctx, List<Long> proIds) {
        Deadline deadline = ctx.deadline();

        var availability = optional("availability", Duration.ofMillis(120), deadline, Map.<Long, Availability>of(),
                () -> withPermit(availabilityPermits,
                        () -> availabilityClient.batchGet(proIds, ctx.when(), deadline.remaining())));
        var budgets = optional("budget", Duration.ofMillis(40), deadline, Map.<Long, BudgetSnapshot>of(),
                () -> budgetSnapshots.batchGet(proIds));
        var quality = optional("quality", Duration.ofMillis(80), deadline, Map.<Long, QualityScore>of(),
                () -> qualityClient.batchGet(proIds, deadline.remaining()));

        CompletableFuture.allOf(availability.future(), budgets.future(), quality.future()).join();  // bounded by the caps
        return new Enrichment(availability.future().join(), budgets.future().join(), quality.future().join(),
                Stream.of(availability, budgets, quality).filter(Signal::degraded).map(Signal::name).toList());
    }

    private <T> Signal<T> optional(String name, Duration cap, Deadline deadline, T fallback, Supplier<T> call) {
        Duration budget = cap.compareTo(deadline.remaining()) < 0 ? cap : deadline.remaining();
        AtomicBoolean degraded = new AtomicBoolean();
        CompletableFuture<T> f = CompletableFuture.supplyAsync(call, io)
                .orTimeout(budget.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionally(ex -> {                         // timeout, open breaker, bulkhead full, 5xx
                    degraded.set(true);
                    meters.counter("match.enrichment.degraded", "signal", name).increment();
                    return fallback;
                });
        return new Signal<>(name, f, degraded);
    }

    private static <T> T withPermit(Semaphore permits, Supplier<T> call) {
        if (!permits.tryAcquire()) throw new BulkheadFullException();   // shed, do not queue
        try { return call.get(); } finally { permits.release(); }
    }

    private record Signal<T>(String name, CompletableFuture<T> future, AtomicBoolean flag) {
        boolean degraded() { return flag.get(); }
    }
}
```

The clients pass `deadline.remaining()` into the HTTP request timeout so that the socket is released at about the same time the future gives up. `orTimeout` completes the future; it does not stop the task.

### 4.5 Configuration

```yaml
spring:
  jpa:
    open-in-view: false
  datasource:
    hikari:
      maximum-pool-size: 10               # charges are ~4 ms; 10 connections is ~2,500 tx/s of capacity per pod
      minimum-idle: 10
      connection-timeout: 500             # ms; fail fast
      data-source-properties:
        options: "-c lock_timeout=300 -c statement_timeout=1000 -c idle_in_transaction_session_timeout=3000"

resilience4j:
  circuitbreaker:
    instances:
      availability:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 100
        failure-rate-threshold: 50
        slow-call-duration-threshold: 120ms
        slow-call-rate-threshold: 50
        wait-duration-in-open-state: 5s
        permitted-number-of-calls-in-half-open-state: 5

# Application-specific namespace (not a framework key set)
matching:
  deadline: 250ms                         # server-side budget inside the 300 ms p99 target
  low-budget-threshold-multiplier: 1.0    # has_budget=false when remaining < 1.0 x max price in the pro's categories
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Where is the budget enforced?

**Both, with different roles.** The match-time check is an **advisory filter**: it stops the product from showing pros who almost certainly cannot take the lead. The contact-time conditional update is the **guarantee**. Between the two, minutes or hours pass and other customers contact the same pro, so match-time eligibility is stale by construction; no amount of cache freshness removes that.

**Reservation at match time** fails on arithmetic. 5 million searches a day show 20 pros each: 100 million reservations a day against 100,000 charged leads, a ratio of 1,000 to 1. A pro with a $100 budget and $18 leads would be fully reserved after being shown six times, long before any customer contacts them; they would vanish from results while spending nothing. You would also need expiry for every reservation, and 100 million writes a day on the money database for an advisory purpose. Reservations make sense when display-to-purchase conversion is high and the hold is short (a seat, a cart). Here it is 0.1%.

#### A2. Candidate retrieval

Pros declare categories and a service area. Expand the service area to a set of zip codes at write time and index it. A search is then two exact-match term filters — `categories = 310 AND service_zips = "94107"` — plus `active = true AND has_budget = true`. Term filters over 300,000 documents are cached bitsets; this is single-digit milliseconds, well inside 40 ms, and avoids geo-distance computation on the hot path. (Radius-based service areas can be expanded to zip codes or geohash cells the same way.)

Alternatives: PostgreSQL with a GIN index over arrays works at this size, but puts read fan-out on the ledger database. An in-process index — a map from (category, zip) to a compressed bitmap of pro ids — is the fastest and fits easily in memory at 300,000 pros; it costs a snapshot-plus-stream refresh in every pod. Start with the search cluster, keep the in-process index as the upgrade.

**Budget in the index:** only a coarse boolean with hysteresis (K5). Exact remaining budget changes on every charge; reindexing per charge is write churn for a value that is stale anyway. The precise advisory value comes from the Redis snapshot during enrichment.

#### A3. Do you need to shard?

No. 100,000 charges a day is about 1 per second on average and 10 per second at peak. One PostgreSQL primary handles thousands of such transactions per second; at 10x growth the answer is still no. Proposing shards here is a negative signal: it adds cross-shard reporting, operational load, and failure modes for a problem that does not exist.

The **hot spot is the per-pro budget row**, not total volume: all charges and refunds for one pro in one week serialize on one row (J7).

**Partitioning the charge table:** 36.5 million rows a year is small; leave it unpartitioned. This matters for correctness, not only convenience: in PostgreSQL a unique constraint on a partitioned table must include the partition key, so partitioning `lead_charge` by `created_at` would turn `UNIQUE (pro_id, request_id)` into `UNIQUE (pro_id, request_id, created_at)` and silently stop preventing double charges. If retention ever forces partitioning, partition by a value derived deterministically from the dedup key (for example the request's creation month carried in the command), never by insert time. The outbox is the table to partition by day (topic 01). The match decision log goes to Kafka and the analytics store, never to this database.

#### A4. Single points of failure

| Component down or slow | What still works | Mitigation |
|---|---|---|
| Ledger database | Matching (index, Redis). Contacts cannot be charged | Synchronous replica and automated failover (tens of seconds). During the gap, accept the contact into a durable queue and charge when the primary returns; the customer is told "request sent". A charge that then fails on budget follows the A5 policy |
| Pricing rules service | Everything: rule tables are cached in-process with last-known-good, and the price is **snapshotted in the quote** at match time, so charging needs no live pricing call | Version every rule set; store `pricing_version` on the lead for audit |
| Budget snapshot cache (Redis) | Matching, degraded: unknown budget is treated as eligible, and the charge-time check still protects the invariant. More contacts hit exhausted pros | Short timeout, fallback to "unknown"; watch the exhausted-at-contact rate |
| Candidate index | Charging. **No matching** — the one hard dependency of the read path | Multi-zone cluster; cached result sets for the most popular (category, zip) pairs; the in-process index from A2 removes this dependency entirely |
| Availability or quality service | Matching, degraded (J2): availability unknown means "do not filter", quality falls back to the score stored in the index | Deadline, circuit breaker, bulkhead |
| Event pipeline (CDC, Kafka) | Matching and charging. Budget view goes stale; notifications and invoicing lag | Alert on outbox-to-consumer lag; the hysteresis threshold bounds the damage |

The Staff point: decide for every signal whether its absence means "exclude" or "include", and make sure no optional dependency can turn the answer into "nobody".

#### A5. Consistency versus availability

The ledger is strictly consistent: the conditional update never lets spent exceed the limit. The matching view is eventually consistent and will show some pros who are out of budget by the time the customer acts.

When a contact fails the budget check, the options are:

| Option | Customer | Pro | Platform |
|---|---|---|---|
| Reject the contact | Sees "pro unavailable" after choosing them: the worst experience on the page | Loses a job they wanted | No revenue, no leak |
| Deliver the lead, charge nothing ("comp") | Seamless | Gets a free lead | Revenue leak, bounded by how stale the view is |
| Deliver and charge over the limit | Seamless | Charged more than they agreed to | Breaks the stated invariant; trust and legal exposure unless it is a disclosed policy (A7) |
| Queue and charge next week | Seamless | Surprise charge against a future week | Confusing; hard to refund coherently |

**Choice: comp, with a cap and an alarm.** Deliver the lead as a `lead_charge` row with price zero and a `COMPED` reason, so the ledger still records it. Cap comps per pro per week (for example one), after which contacts are rejected and the pro is removed from the index immediately. The invariant "never charged above the limit" holds; the cost is a measurable, bounded amount of free leads.

Bounding the frequency: the low-budget threshold removes a pro from results before they are actually at zero (K5), the budget view lags by well under a second in steady state, and the metric `contacts failing on budget / contacts` has an alert at around 0.5%. If that number rises, the event pipeline is lagging or the threshold is too loose.

#### A6. Latency versus throughput on the match path

- **Enrich everything, then filter:** three batched calls with 800 ids each. Simple, but pays the largest payloads and the downstream cost for 500 candidates that a local filter would have removed for free.
- **Filter, then enrich (chosen):** local filters first (paused, blocked, category requirements) cut 800 to about 300; batched enrichment for 300; then the filters that need remote signals. Less downstream load, smaller responses, same number of round trips.
- **Per-candidate calls:** 300 x 3 = 900 calls per search, 1.8 million calls/s at design peak. Never. Every enrichment API must be a batch API, and the filter interface takes the set for that reason (J4).
- **Rank late:** compute expensive ranking features only for candidates that survived every filter.

**Batch size is itself a latency/throughput knob.** One request with 300 ids is one unit of tail-latency risk; splitting into three parallel requests of 100 lowers per-call latency but triples the chance that one of them is slow, so p99 can get worse. Split only when the downstream cost grows faster than linearly with batch size.

**Hedged requests** suit idempotent reads with a long tail: if the first availability call has not answered by its p95 (say 40 ms), send a second to another instance and take whichever returns first. Cost is about 5% extra load in steady state. The danger is that when the dependency is slow for everyone, hedging doubles the load on it. Hedge only while the circuit is closed and cap hedges with a budget (for example at most 5% of calls in a rolling window).

#### A7. [Staff] Product changes

**(a) Soft budgets — one lead over the limit.** This is a ledger change of one predicate, and a new, explicit invariant. "Charge if any budget remains" is `WHERE spent_minor < limit_minor`; the maximum overshoot is then the largest lead price minus one cent, which for a $150 lead on a $50 budget is not what anyone meant. Bound it: `WHERE spent_minor + :price <= limit_minor + overshoot_allowance_minor`, with the allowance stored on the period row (for example the lesser of 20% of the limit and one average lead). The new invariant is "spend never exceeds limit plus allowance", it is still enforced atomically, and the pro-facing terms must say so. The matching `BudgetFilter` uses the same formula.

**(b) Pacing.** Pacing is a **matching** concern, not a ledger concern. The ledger still enforces only the weekly cap. Add a pacing step in the chain (a filter whose rule is selected per pro: none, even daily, front-loaded): compare actual spend so far with the target spend curve for this point in the week, and if the pro is ahead, show them with a probability below one, or only for higher-value requests. This throttles exposure smoothly instead of hard-stopping at a daily sub-cap, which would recreate the "missed a lead by $2" complaint six more times a week. The inputs are already in the Redis snapshot. Pacing decisions are logged as rejections with a reason, so "why was I not shown?" still has an answer.

**(c) A second region.** Matching is read-only against the index and cache: run it in both regions. The ledger must not have two writers for one budget row, or the conditional update stops being atomic. Options:
- **Single home region for the ledger** (chosen): contacts from the other region make one cross-region call, about 60–80 ms extra on a path with a 100 ms target, so relax the target for remote contacts or acknowledge the customer first and charge asynchronously. On regional failure, promote the replica; contacts queue meanwhile (A4).
- **Home region per pro:** the pro's budget lives in the region nearest their service area; most contacts are then local. Good fit, because demand for a pro is geographically local.
- **Split the budget between regions (escrow):** each region owns a share and spends it locally with no coordination; shares are rebalanced in the background. Never overspends, can strand budget in the wrong region. Worth it only if cross-region latency on contact is unacceptable.

Avoid multi-writer replication with conflict resolution for a counter that carries a hard cap: merging two concurrent increments is easy, but enforcing "sum does not exceed the limit" across writers is exactly the problem that needs coordination.

### Java, Spring Boot, and concurrency

#### J1. Check-then-charge

**Why $160 was charged.** The method reads the row, decides in Java, and writes. All four transactions read `spent = 60` before any of them commits (at `READ COMMITTED` a plain `SELECT` takes no lock and sees only committed data). Each computes 60 + 25 = 85, which is within 100, so each passes the check, and each inserts a lead. Four leads at $25 on top of $60 is $160.

**Why the row says $85.** Hibernate writes the value held in the entity: `UPDATE budget SET spent = 85 WHERE id = ?`. The first update takes the row lock; the other three wait, then each overwrites 85 with 85. Three increments are lost. So there are two defects: the invariant is broken, and the counter no longer matches the ledger, which hides the overspend from anyone looking at the budget row.

**Fixes:**

| Fix | How it works | Trade-off |
|---|---|---|
| **Conditional relative update** (chosen): `SET spent = spent + :p WHERE ... AND spent + :p <= limit` | The check moves into the statement that takes the row lock (K1) | One round trip; no retries; you must read the affected-row count; bypasses entity state (J6) |
| **Optimistic locking**: `@Version` on the entity | The update adds `AND version = ?`; three of four fail with an optimistic lock exception and must be retried in a new transaction | Correct. Under a per-pro burst most attempts fail and retry, each retry re-reading and re-checking; work grows with contention. Good where conflicts are rare (topic 01) |
| **Pessimistic locking**: `SELECT ... FOR UPDATE`, then check and write | Readers queue on the row lock, each sees the latest value | Correct and simple to reason about; one extra round trip while holding the lock, and the lock is held across Java code. Sizing and timeouts for this are topic 03 |

The conditional update is preferred because the decision needs nothing except values in the row itself. If the rule needed data from other tables or services, `FOR UPDATE` would be the better tool.

**Why not `synchronized`:** it serializes threads in one JVM; there are several pods. Even on one pod, the lock would be released when the method returns, which is **before** the transactional proxy commits, so the next thread can read the uncommitted-and-therefore-invisible old value. And it would serialize all pros, not one.

**Why not a Redis lock:** it adds a network round trip and a second system to the money path, and it can be held by two clients at once if the holder pauses (GC, CPU throttling) past the lock's expiry — unless you add fencing tokens that the database checks, at which point the database is doing the real work anyway. The row lock is already there, is released exactly at commit or rollback, and cannot expire early.

#### J2. Fan-out without deadlines

**Executor.** `supplyAsync` without an executor uses `ForkJoinPool.commonPool()`, whose parallelism defaults to the number of available processors minus one: **3 threads** on a 4-CPU pod. (With a container limit of 2 CPUs or fewer the behaviour changes again; see topic 04.) That pool is shared by everything in the JVM that uses the default: other `CompletableFuture` code, parallel streams.

**The failure, with numbers.**
- Healthy: 50 requests/s x 3 tasks x about 15 ms = 2.25 threads busy out of 3. Already 75% utilized; nobody noticed.
- Availability at 5 s: each availability task holds a worker for 5 s. Three such tasks and the pool is full. Its capacity is now 3 / 5 = 0.6 tasks per second, against 150 submitted per second.
- The budget and quality tasks, which are healthy, sit in the queue **behind** availability tasks. Fast dependencies are starved by the slow one because they share threads.
- Every request thread is parked in `join()`, which has no timeout. At 50 requests/s, Tomcat's 200 threads are gone in 4 seconds. From then on the pod serves nothing, including categories that ignore availability, health checks on the same connector, and unrelated endpoints.
- The task queue is unbounded, so it grows until memory pressure adds GC pauses to the incident. Recovery does not happen by itself when availability heals, because the backlog must drain first.

**Rewrite** (section 4.4):
- **Mandatory:** candidate retrieval and pricing. Without candidates there is no answer; pricing is in-process. If retrieval fails, return an error (or cached results for popular queries).
- **Optional, with caps and fallbacks:** availability (120 ms; fallback: do not filter on availability), budget snapshot (40 ms; fallback: unknown means eligible, the charge decides), quality (80 ms; fallback: the score stored in the index). Each cap is the smaller of its own limit and the time left in the request deadline.
- **Isolation:** a dedicated executor so nothing shares the common pool; a semaphore per dependency because virtual threads remove the natural concurrency limit a thread pool used to give you (topic 06); a circuit breaker on each client so that a dependency known to be slow is skipped immediately instead of costing 120 ms per request.
- **Response:** results plus `"degraded": ["availability"]`. The client may show "availability unconfirmed"; ranking can demote unverified candidates. Emit a counter per degraded signal and alert on its rate.

**`orTimeout` versus `completeOnTimeout`.** `orTimeout` completes the future exceptionally with `TimeoutException`; `completeOnTimeout` completes it normally with a supplied value. The code uses `orTimeout` followed by `exceptionally` so that timeouts, open breakers, and errors all flow through one fallback path and are counted as degraded. In both cases the **underlying task keeps running**: completing a `CompletableFuture` does not interrupt the thread executing its supplier, and neither does `cancel(true)`. The thread stays blocked in the HTTP call until that call returns or hits its own timeout. That is why the HTTP request timeout must be set from the remaining deadline (J3): otherwise timed-out work piles up invisibly, holding sockets, permits, and downstream capacity.

`StructuredTaskScope` expresses this more directly (child tasks are cancelled, by interruption, when the scope ends), and virtual threads respond to interruption in blocking I/O. It is a preview API in JDK 21 and its shape changed in later releases, so check the JDK you ship on before depending on it.

#### J3. Deadline budget

| Stage | p99 budget |
|---|---|
| Gateway, auth, deserialization | 15 ms |
| Candidate retrieval | 40 ms |
| Local filters | 5 ms |
| Enrichment fan-out (parallel; the largest cap) | 120 ms |
| Pricing, remote-signal filters | 10 ms |
| Ranking | 30 ms |
| Quote write (Redis pipeline), serialization | 15 ms |
| Slack | 65 ms |
| **Total** | **300 ms** |

Budgets are for the tail; the median sums to far less. The slack is not waste: p99s of sequential stages do not add neatly, and a GC pause or a retried connection needs somewhere to go.

**Propagation.** Create a `Deadline` when the request arrives (server-side 250 ms inside the 300 ms target). Pass it through the `MatchContext`. Every client call computes its timeout as the smaller of its own cap and `deadline.remaining()`, and forwards the remaining time to the downstream service in a header (gRPC does this natively with deadlines) so that the callee can stop working on a request nobody is waiting for. A stage that finds the deadline expired skips itself: the chain runner checks before each filter.

**Retries.** Allowed only if all of these hold: the call is idempotent; the remaining time exceeds the call's typical p99; the failure was fast (connection refused, 503), not a timeout — retrying after a timeout means the budget is already spent; and a retry budget permits it (retries at most 10% of calls over a rolling window), so retries cannot amplify an outage. In this path that leaves room for at most one retry of a fast failure in enrichment.

**HTTP timeouts versus future timeouts.** The client's connect and response timeouts must be less than or equal to the future's cap. If the future gives up at 120 ms and the socket read is allowed 30 s, the caller has moved on while a thread, a connection, and a bulkhead permit stay occupied for 30 s; under a slow dependency the permits run out and the bulkhead rejects everything, which is safe but means the pool of "abandoned" calls is doing nothing useful. Also set connection-acquisition timeouts on the HTTP connection pool, a frequently forgotten third timeout whose default in several clients is long or infinite.

#### J4. Filter chain

**Design** (section 2). Each rule is a `MatchFilter` bean with a name; Spring injects them as an ordered list (`@Order`); `MatchFilterChain` runs them in sequence and stops when no candidates remain or the deadline has passed. Adding a rule is adding a class. Category-specific or experimental rules are enabled through configuration read by the filter itself, so the chain stays a plain list.

This is the "pipeline" variant of Chain of Responsibility: every link gets a turn and narrows the set, and the chain ends early when there is nothing left. In the textbook variant each handler decides whether to handle the request or pass it on, and exactly one handles it. Say which one you mean; interviewers sometimes probe the difference.

**Why the set, not a single candidate.** A per-candidate `boolean accept(Candidate)` invites a remote call per candidate inside the loop — the N+1 problem with HTTP instead of SQL (300 candidates x 3 signals). A set-based filter makes one batched lookup, or better, reads from the enrichment already fetched in parallel. Filters themselves do no I/O in this design: I/O happens once, concurrently, in the enricher; filters are pure functions over context plus candidates, which also makes them trivial to unit test.

**Ordering.** Cheapest and most selective first: local, in-memory rules (paused, blocked, category requirements) run before enrichment so that fewer ids are sent downstream; remote-signal rules run after. Among filters of equal cost, put the one that rejects the most first. The order is declared, not incidental, and a test asserts it.

**"Why was I not shown?"** `CandidateSet.rejectIf` records `(proId, filter name, reason)` for every rejection. The match decision — retrieved, rejected by which filter and why, or ranked at position N — is emitted to the decision log (Kafka to the analytics store), keyed by request and pro. The pro-facing endpoint reads it. Because the first rejecting filter is the recorded reason, ordering affects the explanation: a paused pro with no budget is told "paused". Candidates never retrieved (wrong category or zip) are explained by re-evaluating targeting on demand, since logging 300,000 non-candidates per search is not feasible. Log every decision for candidates that passed retrieval if cost allows, otherwise sample searches but always log for pros who opted into diagnostics.

**Why pricing is Strategy.** A filter chain applies **all** links in sequence and each can veto. Pricing selects **one** algorithm out of several interchangeable ones based on the category's configuration and returns a value; flat, job-size, and demand-adjusted pricing are never combined in sequence. If pricing were a chain link, it would need to mutate candidates and its position would matter for unrelated reasons. Keeping it separate also means the quote (price plus `pricing_version`) can be produced and audited independently of eligibility.

#### J5. Scheduled budget reset

Problems with the cron reset:

1. **Time zones.** It fires at server midnight. A pro in Honolulu gets their Monday reset on Sunday afternoon; the requirement is Monday 00:00 local time for each pro.
2. **Race with in-flight charges.** A charge that read or updated the row just before the reset can commit just after it. With the J1-style code the stale absolute write puts last week's total back; even with a relative update, a charge for a contact made at 23:59:59 lands in the new week or the old depending on lock order, with no record of which.
3. **Refunds hit the wrong week.** A refund today for a lead charged last week decrements this week's `spent`, either giving the pro extra budget or driving the counter negative.
4. **One giant transaction.** `UPDATE` of 300,000 rows holds 300,000 row locks until commit. Every charge in that window waits (lock waits, pool pressure: topic 03), and the update leaves 300,000 dead row versions for vacuum.
5. **History is destroyed.** After the reset, last week's spent value is gone from this table; reconciliation and "what did I spend last week?" depend on recomputing from leads.
6. **Missed or repeated runs.** If no pod is up at that instant (deploy, outage), nothing resets, and `@Scheduled` does not catch up. With several pods each runs it (topic 25); a repeat run minutes later wipes Monday's early charges.
7. **Mid-run failure.** A timeout or deadlock rolls back the whole update; a retry later resets pros who have already been charged this week.
8. **Clock dependence.** Correctness depends on when a job happened to run, which is not something the data records.

**The design with no job** (K4): the budget row's key includes the week. A charge computes "which week is it for this pro right now" and addresses that row; the first charge of a new week creates it with zero spent. Nothing ever resets, so nothing races with a reset. A refund addresses the row named by the lead's stored `period_start`. Old rows are history. The only time-dependent step is computing a date, and a contact arriving within milliseconds of midnight lands in one week or the other, deterministically recorded on the lead row.

#### J6. Limit changes, money types, and stale entities

**Lowering the limit during a charge.** The limit change is `UPDATE budget_period SET limit_minor = :new, version = version + 1 WHERE pro_id = ? AND period_start = ?` (plus `pro_budget` for future weeks) in one transaction. It takes the same row lock as a charge, so the two serialize. If the charge commits first, it was legitimately within the old limit; the limit then drops to $50 with $120 or more spent. If the limit change commits first, the charge's predicate is re-evaluated against the new row and fails. Either order is a valid history. After the change `spent > limit`, which is why there is no `CHECK (spent <= limit)`: the invariant is "no charge is **accepted** that would take spent above the limit in force at that moment", not "spent never exceeds the current limit". Nothing already charged is refunded. Reject negative limits with a constraint. Raising the limit works the same way and takes effect for the next charge; the event carries the new absolute values to the matching view.

**Money types.**
- `double`: binary floating point cannot represent most decimal fractions; `0.1 + 0.2 != 0.3`. Sums drift by fractions of a cent, comparisons against the limit flip at the boundary, and totals stop matching the ledger.
- `BigDecimal.equals` compares scale as well as value: `new BigDecimal("25.0").equals(new BigDecimal("25.00"))` is false, so it misbehaves as a map key or in equality checks; `compareTo` is the value comparison. It also allocates on every operation.
- Use **`long` minor units with a currency code** in storage, events, and the ledger path. Percent-based pricing rules may use `BigDecimal` internally with an explicit rounding mode, and convert to minor units once, at the boundary, so that rounding happens in exactly one documented place. Never sum amounts of different currencies; the currency sits beside every amount.

**Stale entity after a bulk update.** A `@Modifying` JPQL or native update goes straight to the database and does not touch entities already loaded in the persistence context. The `Budget` entity loaded earlier still holds the old `spent`, and another `findById` in the same transaction returns that same cached instance without querying. The response therefore reports the pre-charge value. Worse, if anything later marks that entity dirty, Hibernate flushes the stale `spent` back and undoes the increment — the J1 lost update again. Fixes: do not load the entity on this path at all; get the new values from `UPDATE ... RETURNING` (section 4.1); or use `@Modifying(clearAutomatically = true, flushAutomatically = true)` and re-read. Mixing entity state and bulk SQL on the same rows in one transaction is the thing to avoid.

#### J7. [Staff] The hot pro

**Ceiling.** Every charge for one pro in one week updates one row, and the row lock is held from the conditional update until commit. With an insert, the update, an outbox insert, and a synchronous-replica commit, that is about 4 ms, so one budget row supports roughly **250 charges per second**. Other pros are unaffected.

**What 300 simultaneous attempts experience.** They queue on the row lock. The last one waits about 1.2 s if nothing bounds it. With `lock_timeout = 300 ms`, about 75 succeed in the first 300 ms and the rest fail fast with a lock timeout that the service maps to a retryable response; the client retries with the same (pro, request) pair and the unique constraint keeps that safe. While waiting, each request holds a pooled connection, so the pool must be sized for that or protected by a small per-pro concurrency limit in the service (the mechanics are topic 03). Since a duplicate request blocks on the unique index before reaching the budget row, retries of already-charged contacts do not add to the queue.

**What to change.**
1. First ask whether it is real: 300 contacts in a second for one account is far outside the stated load (10 charges/s platform-wide). State the ceiling, set `lock_timeout`, add a metric for lock wait on the budget row, and move on.
2. If national accounts are a real segment, model them correctly: **a budget per location** (or per metro) under one account. That matches how such businesses allocate spend, and it spreads contention across rows with no new machinery.
3. Keep the transaction as short as it is. Do not add anything between the update and the commit.

**What not to build** unless measurements demand it: a Redis token scheme. If it were needed, the shape is to move a chunk of budget (say $200) from the ledger into Redis in one transaction, decrement there with an atomic script, write lead rows asynchronously, and return unused chunks at the end of the week. It never overspends (tokens exist only if the ledger released them), but it adds a second source of truth for money, a window where charged leads are not yet in the ledger, stranded budget when a node fails, and a reconciliation job to make it all trustworthy. That is a large permanent cost to raise a ceiling nobody is hitting.

### Database, transactions, and Kafka

#### K1. The conditional update

```sql
UPDATE budget_period
   SET spent_minor = spent_minor + :price,
       version     = version + 1
 WHERE pro_id = :pro_id
   AND period_start = :period
   AND spent_minor + :price <= limit_minor;
```

**Why it is correct at `READ COMMITTED`.** Two transactions, T1 and T2, run it for the same row with spent = 80, limit = 100, price = 15 each.
1. Both find the row through the primary key. T1 locks it and updates spent to 95.
2. T2 reaches the same row, finds it locked by an in-progress transaction, and **waits**.
3. T1 commits. PostgreSQL does not let T2 apply its update to the old row version: it fetches the latest committed version and **re-evaluates the `WHERE` clause** against it. 95 + 15 = 110 is greater than 100, so the row no longer qualifies; T2 updates zero rows.
4. Had T1 rolled back, T2 would proceed against the original row and succeed.

The two properties that matter: the predicate is evaluated on the version of the row that is actually being updated, under its lock; and the new value is computed **relative** to that version (`spent_minor + :price`), not from a number read earlier. The J1 code violates both. This statement references only columns of the one target row, which keeps the re-evaluation reasoning simple; if the predicate depended on other tables, the re-check would not re-read them in the same way, and `FOR UPDATE` on those rows or a higher isolation level would be needed.

**Zero rows affected** can mean (a) the budget would be exceeded, or (b) the row does not exist (no budget configured, or the week's row was not created). The ensure-row insert just before makes (b) mean "pro has no budget configuration". To distinguish for the response and for metrics, on the zero-row path read the row: missing → `NO_BUDGET`, present → `BUDGET_EXHAUSTED` with the remaining amount. That extra read happens only on the failure path. Do not replace the affected-row check with a prior `SELECT`; that reintroduces the race.

**Index.** The primary key `(pro_id, period_start)` identifies exactly one row. No other index is needed, and none should be added to this table lightly: fewer indexes means cheaper updates, and when no indexed column changes PostgreSQL can usually perform the update without touching any index at all (a heap-only tuple update), which keeps the hot row cheap.

#### K2. Never charge twice

**Uniqueness rule:** `UNIQUE (pro_id, request_id)` on `lead_charge`: a pro is charged at most once per customer request. This is a **business key**, so it covers every source of duplication with one mechanism — a double tap (two HTTP requests with different request ids at the transport level), a client retry after a timeout whose first attempt actually committed, and a redelivered event — without relying on the client to send a stable idempotency token. (Token-based idempotency with stored responses is topic 02; it is the right tool when no natural key exists.)

**Statement order** (section 4.1): insert the lead first, then the budget update, then the outbox row, all in one transaction.
- Insert-first means a duplicate is detected before the hot budget row is locked; duplicates never queue behind real charges.
- Both statements are in one transaction, so there is no state in which the budget moved without a lead or a lead exists without the budget having moved. If the budget update affects zero rows, the exception rolls back the insert.
- The reverse order would also be atomic, but every duplicate would take and hold the budget row lock just to discover it was a duplicate.

**Two identical concurrent requests, first one rolled back.** Request B's `INSERT ... ON CONFLICT DO NOTHING` finds A's uncommitted row in the unique index and waits for A to finish. If A commits, B inserts nothing and returns the existing lead (200, same body). If A rolls back because the budget was exhausted, A's row is gone, B's insert proceeds, and B then fails the budget check on its own merits. Either way: at most one lead, and the outcome reflects the committed state. `DO NOTHING` waits rather than skipping in this situation, which is what makes it safe.

**Consumers** of `LeadCharged` (invoicing, notifications) deduplicate on `eventId` or, better, on `lead_id`, in the same transaction as their own effect (topic 01, K5).

#### K3. Refunds

**Which budget changes.** The row for the week the lead was charged in: `lead_charge.period_start` is stored for exactly this purpose. A refund today of last week's lead reduces last week's `spent`; this week's budget is untouched. The pro gets their money back through invoicing, not as extra headroom this week. If the lead was charged this week, the refund frees budget immediately and the event updates the matching view.

**The three cases:**
- **Same refund submitted twice:** `lead_refund.refund_id` is the primary key and the insert uses `ON CONFLICT DO NOTHING`; the second attempt inserts nothing and returns the original outcome. The support tool must generate the `refundId` once per intended refund, not once per click.
- **Concurrent partial refunds exceeding the price:** both run `UPDATE lead_charge SET refunded_minor = refunded_minor + :amt WHERE ... AND refunded_minor + :amt <= price_minor`. They serialize on the lead row; the second is re-evaluated against the first's result and affects zero rows, which rolls back its `lead_refund` insert. The `CHECK (refunded_minor BETWEEN 0 AND price_minor)` constraint backs this up if someone writes a different code path.
- **Refund and charge at the same moment for one pro:** both update the same `budget_period` row with relative arithmetic; the row lock orders them. If the refund commits first, the charge sees the freed budget; if the charge goes first, it is judged against the pre-refund value. Both are valid.

**Deadlock analysis.** Charge locks: its new `lead_charge` row (visible to nobody else, except an identical request waiting on the unique index), then `budget_period`. Refund locks: its new `lead_refund` row, then the existing `lead_charge` row, then `budget_period`. For a deadlock, two transactions must each hold a lock the other wants. A refund holding lead L and waiting for the budget row is blocked by a charge that holds the budget row; that charge already holds everything it will ever need (its own new lead row was inserted first), so it never waits for L. Two refunds for different leads of one pro contend only on the budget row, taken last by both. Two refunds for the same lead queue on the lead row. No cycle is possible as long as every transaction takes the budget row **last** and touches only one budget row. A transfer between two budget rows would need ordered locking (topic 02).

**`LeadRefunded` before `LeadCharged` at a consumer.** In the ledger database this cannot happen: a refund needs an existing charge row. A downstream consumer can still see them in the wrong order (redrive from a retry topic, a rebuilt consumer). The invoicing consumer should not fail or drop the refund: it upserts its own row keyed by `lead_id`, storing the refund as "refund recorded, charge pending", and when the charge event arrives it completes the picture. Refund events carry absolute values (`refundedMinor` total so far, plus the lead's `priceMinor`), so applying the latest is sufficient. This is the version-guard idea of topic 01 and the reversal-before-authorization handling of topic 08.

#### K4. Period-keyed budgets

**Schema:** `budget_period (pro_id, period_start, limit_minor, spent_minor, version)` with primary key `(pro_id, period_start)` (section 2).

**Who creates the row.** The first charge of the week, lazily, inside the charge transaction: `INSERT ... SELECT weekly_limit_minor FROM pro_budget ... ON CONFLICT (pro_id, period_start) DO NOTHING`, immediately followed by the conditional update. Concurrent first charges: one insert wins; the others wait on the unique index until it commits, then do nothing; all of them then run the conditional update against the same committed row. No duplicate-key error, no lost charge. Two details:
- Do not collapse the two statements into one upsert that sets `spent_minor = :price` on insert, unless the insert branch also checks `:price <= limit`. It is easy to write an upsert whose insert path skips the limit check.
- Do not pre-create rows with a job. 300,000 inserts every week for pros who may receive no leads is waste, and it reintroduces a scheduled dependency. Reads treat "no row" as "spent zero, limit from `pro_budget`".

**Computing the period.** Take the current instant, convert to the pro's IANA time zone, take the local **date**, and go back to Monday (section 4.3). At 2026-11-30 08:00 UTC it is Monday 03:00 in New York (period 2026-11-30) and Sunday 22:00 in Honolulu (period 2026-11-23). Because the key is a calendar date, daylight-saving transitions do not matter: a week containing a transition is 167 or 169 hours long, and nothing in the design cares. Compute the period once per request and pass it into the transaction, so that the lead row and the budget row always agree even if midnight passes mid-request. Pod clock skew of a few milliseconds only decides which week a contact at the exact boundary belongs to, and that choice is recorded on the lead.

**Time zone change mid-week.** Changing the zone could make "the current week" jump to a different date, giving the pro a fresh row (a free reset) or skipping one. Rule: a time zone change takes effect from the next period. Store `time_zone` and an optional `pending_time_zone`, applied when the first row of a later week is created; or simply compute the period with the zone recorded when the current row was created. Either way, state the rule and store what is needed to apply it.

**Mid-week limit change.** One transaction updates `pro_budget.weekly_limit_minor` (the default for future weeks) and, if it exists, the current `budget_period.limit_minor` (bumping `version`). If no row exists yet for this week, only the default changes and the first charge copies it. Past weeks are never touched.

#### K5. Stale eligibility

**Sources of staleness:**

| Source | Magnitude |
|---|---|
| Customer think time between seeing results and contacting | Minutes to hours. Dominant, and irreducible |
| Client-side or CDN caching of result pages | Seconds to minutes, if enabled |
| Event pipeline: commit → CDC → Kafka → updater → Redis | Typically under a second; unbounded during a pipeline incident |
| Index refresh for the coarse `has_budget` flag | About a second after the updater writes |
| Limit changes and refunds | Same pipeline as charges |

Because the first row dominates, making the cache perfectly fresh would not make match-time eligibility reliable. The cache needs to be good enough to keep exhausted pros out of results most of the time; the ledger does the rest.

**The pro with $9 left and $8–$40 leads.** They can afford only the cheapest leads. Two layers:
- The **precise filter** (`BudgetFilter`) compares the Redis remaining value with this request's price: shown for an $8 lead, dropped for a $40 one.
- The **coarse index flag** uses hysteresis around a per-pro threshold. Setting `has_budget = false` when remaining falls below the **minimum** price in their categories is exact but flaps and gives no safety margin; using the **maximum** price removes pros who could still take cheap leads. A workable rule: flag off when remaining is below the minimum price (the pro can take nothing), and let the precise filter handle the range in between; flip the flag back on only when remaining rises above a higher mark (after a refund, a limit increase, or a new week), so that it does not oscillate. The week rollover needs no event at all if the updater treats "snapshot period older than the pro's current period" as "full budget".

Tune the margin with the A5 metric: if too many contacts fail on budget, raise the off-threshold (pros leave results a little earlier); if pros complain about unused budget, lower it.

**The metric.** `contacts failing the budget check / total contacts`, overall and per category, plus the count of comped leads and their dollar value. Supporting signals: event pipeline lag in seconds, and the age of the budget snapshot at match time. The first is the business number; the others explain it.

#### K6. Budget events out of order

**How pros ended up with too much remaining budget.** The updater applied events as deltas (`remaining -= price`) or wrote absolute values unconditionally. After the redeploy, a rebalance caused some events to be redelivered (offsets not yet committed), or two consumers briefly processed the same partition (the old owner finishing a batch while the new owner started), or a retry topic redelivered an older event after a newer one. With deltas, a redelivered **refund** adds budget twice. With unconditional absolute writes, an older event overwrites a newer one and restores an earlier, larger remaining value. Keying by `pro_id` gives per-partition order; it does not survive redelivery or retries (topic 01, K3).

**Order-independent design:**
- **Event content:** absolute state, not deltas — `limitMinor` and `spentMinor` after the change — plus `periodStart` and the budget row's `version`, which increments on every change to that row.
- **Update rule:** write the snapshot only if the incoming `(periodStart, version)` is greater than the stored pair, compared as a tuple. Implement it as one atomic step in Redis (a short server-side script that reads the stored pair and conditionally writes), not as a read followed by a write from the consumer.
- **Why the tuple:** `version` restarts at zero for each new period row. Comparing versions alone, the first event of a new week (version 1) would be rejected as older than last week's version 40, and the pro would appear stuck on last week's spend. Comparing versions alone in the other direction, a late refund event for last week (version 41) would overwrite this week's snapshot. With the tuple, a newer period always wins, and events for an older period never touch the current snapshot.
- **Duplicates** are then harmless: the same pair is not greater than itself.
- **Readers** check the period too: a snapshot whose `periodStart` is before the pro's current period means "no spend recorded yet this week".

Refund events for a past period therefore do not change the matching view, which is correct: they do not change this week's budget.

#### K7. Isolation levels

Scenario: limit 100, spent 60, concurrent $25 charges.

**Unmodified J1 code (read, check in Java, write absolute value):**

| Engine and level | Overspend? | What the application observes |
|---|---|---|
| PostgreSQL `READ COMMITTED` | **Yes** | All succeed; later updates overwrite earlier ones (lost update). Silent |
| PostgreSQL `REPEATABLE READ` | No | The second writer waits, then fails with SQLSTATE `40001` ("could not serialize access due to concurrent update"). Must retry the whole transaction, which re-reads 85 and proceeds correctly |
| PostgreSQL `SERIALIZABLE` | No | Same failure as above for this pattern, with additional serialization failures possible from predicate tracking. Must retry |
| MySQL InnoDB `REPEATABLE READ` | **Yes** | The plain `SELECT` is a non-locking snapshot read; the `UPDATE` then acts on the latest committed row and overwrites it. InnoDB does not detect lost updates at this level. Silent |
| MySQL `SERIALIZABLE` | No | Plain `SELECT`s become shared-lock reads (with autocommit off). Both transactions hold a shared lock and both try to upgrade: a deadlock, one is rolled back (error 1213) and must retry |

The trap is that "REPEATABLE READ" protects against this on PostgreSQL and does not on MySQL. Never rely on the isolation level name; know the engine.

**Conditional update from K1:**

| Engine and level | Overspend? | Behaviour |
|---|---|---|
| PostgreSQL `READ COMMITTED` | No | Second writer waits, predicate re-evaluated, zero rows if over the limit. No errors, no retries |
| PostgreSQL `REPEATABLE READ` / `SERIALIZABLE` | No | Second writer fails with `40001` whenever the row changed after its snapshot, even when there was plenty of budget. Correct but needs a retry loop and wastes work under bursts |
| MySQL InnoDB, any level | No | `UPDATE` always reads the latest committed row under an exclusive lock and evaluates the predicate there |

**Production choice: `READ COMMITTED`.** The statement carries its own correctness, so a higher level adds only spurious failures and retry code on the hottest path. Higher isolation is the right tool when the invariant spans rows that no single statement locks (write skew, topic 05). Here the invariant lives in one row, so the cheapest level is also the most robust.

#### K8. [Staff] Proving the money is right

**Source of truth and derived data.** `lead_charge` rows (with their `refunded_minor` and the `lead_refund` rows behind them) are the facts: each is an individual, explainable charge. `budget_period.spent_minor` is a **derived counter**, maintained in the same transaction as the facts purely so that the cap can be checked in one row. Invoices and finance reports are computed from the ledger rows, never from the counter.

**Reconciliation query:**

```sql
SELECT bp.pro_id, bp.period_start, bp.spent_minor AS counter,
       COALESCE(SUM(lc.price_minor - lc.refunded_minor), 0) AS ledger
  FROM budget_period bp
  LEFT JOIN lead_charge lc
         ON lc.pro_id = bp.pro_id AND lc.period_start = bp.period_start
 WHERE bp.period_start >= :from
 GROUP BY bp.pro_id, bp.period_start, bp.spent_minor
HAVING bp.spent_minor <> COALESCE(SUM(lc.price_minor - lc.refunded_minor), 0);
```

`ix_lead_pro_period` with its included columns lets the ledger side be answered from the index. Add the mirror check for lead rows whose `(pro_id, period_start)` has no budget row, and a check that each lead's `refunded_minor` equals the sum of its `lead_refund` rows. Run on a replica: hourly for the current and previous week, in full nightly. A row being charged at the instant of the snapshot can produce a transient difference on a lagging replica only if the query reads the two tables at different points; a single statement sees one consistent snapshot, so any mismatch is real.

To answer finance directly ("was anyone overcharged?"): for every pro and week, net ledger total versus the limit. Since limits can be lowered mid-week, keep a small `budget_limit_change` history (or the `BudgetLimitChanged` events) so that the check is "at the time of each charge, cumulative net spend did not exceed the limit then in force". Without the history you can only assert the weaker statement against the final limit, and every pro who lowered a limit mid-week shows up as a false alarm.

**On a mismatch:** page, do not auto-correct. Freeze nothing by default — the ledger is right and invoices come from it — but record the discrepancy, find the cause, then repair the counter with a guarded statement that sets `spent_minor` from the ledger sum for that one row while holding its lock. Silent automatic repair hides the bug that produced the drift.

**How a mismatch can arise in this design:** not through concurrency, because the facts and the counter change in one transaction. Only through a code path that writes one without the other (a new feature, a data fix run by hand, a migration), a comp or adjustment written with the wrong period, or a restore or failover that lost acknowledged transactions (which is why the replica is synchronous). That short list is the argument for the design: every item is a process failure that reconciliation is designed to catch.

**Invariants enforced by the database:**
- `UNIQUE (pro_id, request_id)` — no double charge, whatever the code does.
- `CHECK (refunded_minor BETWEEN 0 AND price_minor)` — no over-refund.
- `CHECK (spent_minor >= 0)`, `CHECK (limit_minor >= 0)`, `CHECK (price_minor >= 0)`, `CHECK (amount_minor > 0)`.
- Primary key on `refund_id` — refund idempotency.
- Foreign key from refund to lead.
- The cap itself, as the predicate of the only statement that increases `spent_minor`. Optionally revoke direct `UPDATE` on `budget_period` from the application role and expose the charge and refund as the only permitted statements, so that a future code path cannot bypass the predicate.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Pro charged above their limit; counter lower than the sum of leads | Read, check in Java, write absolute value (lost update) | `SET spent = spent + :p WHERE spent + :p <= limit`; act on rows affected |
| Works on PostgreSQL `REPEATABLE READ`, overspends on MySQL `REPEATABLE READ` | InnoDB does not detect lost updates on snapshot reads | Put the check in the `UPDATE`; do not rely on the level's name |
| Same lead charged twice | Double tap, client retry, redelivery | `UNIQUE (pro_id, request_id)`; insert the lead first, in the same transaction as the budget update |
| Matching down when one enrichment service is slow | Common pool (CPUs − 1 threads), `join()` with no timeout | Dedicated executor, per-signal `orTimeout` + fallback, HTTP timeout from remaining deadline, bulkhead, breaker |
| Timed-out calls still consuming sockets and permits | Completing or cancelling a `CompletableFuture` does not stop the task | Client timeout ≤ future timeout; propagate the deadline |
| Monday reset wipes or double-counts charges; refunds hit the wrong week | Cron `UPDATE spent = 0` | One budget row per pro per week, created lazily; leads store their period |
| Response shows old spent value; later flush undoes the charge | Bulk update next to a loaded entity | No entity on this path; `UPDATE ... RETURNING` |
| Pros show more budget than they have after a redeploy | Delta or unconditional writes from redelivered events | Absolute values + `(periodStart, version)` guard, applied atomically |
| Customers contact pros who are out of budget | Match-time view is stale by construction | Charge-time check is the guarantee; hysteresis flag; comp-with-cap policy; alert on the failure rate |
| Double-charge protection vanished after partitioning | Unique constraint had to include the partition key | Do not partition the ledger by insert time; keep the business key unique |
| 400-line eligibility method, a remote call per candidate | Rules and I/O interleaved | Set-based filter chain over pre-fetched enrichment, with recorded rejection reasons |
