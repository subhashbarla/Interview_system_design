# 35 — Problem: Lead Matching and Pro Budget Charging (Thumbtack)

**Self-test sheet. No answers here.** Reference guide: `35-solution-lead-matching-budget.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** budget overspend from check-then-charge, parallel matching fan-out without deadlines, scheduled budget resets racing with charges and refunds, duplicate charging from retries and redelivery.
**Patterns under test:** Chain of Responsibility (matching filters), Strategy (lead pricing).
**Owned elsewhere (cross-referenced only):** hot-row locking and pool sizing under lock waits (03), scheduled-job duplication across pods (25), outbox and version-guarded consumers (01), idempotency keys (02), thread pool starvation mechanics (04), bulkheads and circuit breakers (06).

---

## 1. Business and scale context

### Problem statement

A local-services marketplace connects customers ("I need a plumber in 94107 this week") with professionals ("pros"). Pros set targeting preferences (categories, service area, availability) and a **weekly budget**. They pay **per lead**: when a customer contacts a matched pro, the pro is charged the lead price, which depends on category, location, and job size.

You own two things:

1. **Matching Service** — given a customer request, return a ranked list of eligible pros within a latency budget.
2. **Lead Service** — when a customer contacts a pro, create the lead and charge it against the pro's weekly budget.

The business invariant: **a pro is never charged more than their weekly budget, and never charged twice for the same customer request.**

### Scale

Figures are design assumptions, not published numbers.

| Metric | Value |
|---|---|
| Active pros with budgets | 300,000 |
| Customer searches (match requests) per day | 5 million (average 58/s, peak 400/s; design for 2,000/s) |
| Candidates retrieved per search | about 800 (category + geography), top 20 returned |
| Enrichment calls per search | 3 (availability, budget snapshot, quality score) → 6,000 downstream calls/s at design peak |
| Charged leads per day | 100,000 (average 1.2/s, peak 10/s, bursty per pro) |
| Lead price | $3–$150, average $12 → about $1.2M charged per day |
| Charge row | about 400 bytes → 100K x 400 B x 365 x 5 = about 73 GB in 5 years |
| Budget-period rows | 300K pros x 52 weeks x 5 years = 78 million rows, about 8 GB |
| Match decision log | 5M x 3 KB = 15 GB/day → about 27 TB in 5 years (analytics store, not the OLTP database) |

Note what the numbers say: write throughput is tiny. The difficulty is correctness under per-pro bursts and latency on the read fan-out, not volume.

### Functional requirements

1. Match: return pros that serve the category and location, are not paused, are available, pass a quality bar, are not blocked by the customer, and have enough budget left for this lead's price.
2. Charge: on customer contact, create a lead and add its price to the pro's weekly spend, only if the result stays within the weekly limit.
3. Budgets are weekly, starting Monday 00:00 in the **pro's** time zone. Pros can change the limit at any time.
4. Refunds: a disputed lead can be refunded fully or partially; the refund returns budget to the week it was charged in.
5. Pricing rules differ by category (flat, job-size based, demand adjusted).
6. A pro can ask "why was I not shown for this request?" and get an answer.

### Non-functional requirements

1. Match latency p99 under 300 ms; results may be degraded (missing optional signals) but not absent.
2. Charge latency p99 under 100 ms.
3. Zero overspend, zero double charges. Every charged cent is traceable to a lead row.
4. Matching availability 99.95%; it must survive any single optional dependency being slow or down.

---

## 2. Architecture and scale pressure tests

**A1. Where is the budget enforced?** A pro appears in results at 10:00; the customer taps "contact" at 10:25. Do you check the budget at match time, at contact time, or both? Someone proposes reserving the lead price for every pro shown in results. Evaluate that with numbers.

**A2. Candidate retrieval.** How do you get from 300,000 pros to about 800 candidates for (category, zip code) in under 40 ms? Which store, which index structure? Should "budget remaining" live in that index?

**A3. Do you need to shard?** Look at the write numbers. Where is the real hot spot? Would you partition the charge table, and what does partitioning do to your uniqueness guarantee?

**A4. Single points of failure.** For each of these being down or slow, state what still works: the ledger database, the pricing rules service, the budget snapshot cache, the candidate index, the event pipeline. What must be snapshotted at match time so that charging does not depend on a live pricing call?

**A5. Consistency versus availability.** The budget ledger and the matching view of budgets will disagree for some window. A customer contacts a pro who was shown but has since run out of budget. List the options for what happens next, with the cost of each, and pick one. How do you bound how often it happens?

**A6. Latency versus throughput on the match path.** 800 candidates, three enrichment sources. Compare: enrich all candidates then filter; filter then enrich; per-candidate calls versus batched calls. Where do hedged requests help and what do they cost?

**A7. [Staff] Product changes.** (a) "Soft budgets": never let a pro miss a lead because they were $2 short — allow one lead over the limit. (b) "Pacing": do not let a pro burn the whole week's budget by Monday noon. (c) A second region. For each, say which component changes and what the new invariant is.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Check-then-charge.** Production code:

```java
@Transactional
public Lead charge(long proId, long requestId, BigDecimal price) {
    Budget b = budgetRepo.findByProId(proId);
    if (b.getSpent().add(price).compareTo(b.getWeeklyLimit()) > 0) {
        throw new BudgetExhaustedException(proId);
    }
    b.setSpent(b.getSpent().add(price));
    budgetRepo.save(b);
    return leadRepo.save(new Lead(proId, requestId, price));
}
```

A pro with a $100 limit and $60 spent receives four $25 leads within the same 50 ms on Monday morning. All four are charged. The budget row afterwards shows $85 spent.
- Explain both numbers: why $160 was actually charged and why the row says $85.
- Give three different fixes and the trade-offs between them. Pick one.
- Why is "add `synchronized`" not a fix? Why is a Redis lock a worse fix than any of your three?

**J2. Fan-out without deadlines.** Production code in the Matching Service (4-CPU pods, Tomcat 200 threads, 50 requests/s per pod):

```java
var availability = CompletableFuture.supplyAsync(() -> availabilityClient.batchGet(ids));
var budgets      = CompletableFuture.supplyAsync(() -> budgetClient.batchGet(ids));
var quality      = CompletableFuture.supplyAsync(() -> qualityClient.batchGet(ids));
CompletableFuture.allOf(availability, budgets, quality).join();
```

The availability service degrades from 15 ms to 5 s. Within seconds matching is completely down, including requests for categories where availability is not even used.
- Which executor runs these tasks and how many threads does it have here?
- Walk the failure with arithmetic.
- Rewrite it: which signals are mandatory and which optional, what each timeout is, and what the response looks like when a signal is missing.
- What is the difference between `orTimeout` and `completeOnTimeout`? After either fires, what is the underlying task still doing?

**J3. Deadline budget.** You have 300 ms p99 end to end. Allocate it across retrieval, enrichment, filtering, pricing, ranking, and serialization. How does each downstream client learn how much time is left? When is a retry allowed? What must be true of HTTP client timeouts relative to the future timeouts?

**J4. Filter chain.** Eligibility today is one 400-line method with a dozen `if` blocks and calls to other services inside a per-candidate loop.
- Redesign it as a Chain of Responsibility. Show the interface and how the chain is assembled and ordered.
- Why should a filter receive the candidate set rather than a single candidate?
- How do you order filters, and how does the design answer "why was I not shown?"
- Lead price is computed by one of several algorithms per category. Why is that Strategy and not another link in the chain?

**J5. Scheduled budget reset.** Current implementation:

```java
@Scheduled(cron = "0 0 0 * * MON")
@Transactional
public void resetBudgets() {
    budgetRepo.resetAllSpentToZero();     // UPDATE budget SET spent = 0
}
```

List everything wrong with this (aim for six distinct problems; job duplication across pods is one, covered in topic 25). Then describe a design in which no reset job exists at all.

**J6. Limit changes, money types, and stale entities.**
- A pro lowers their limit from $200 to $50 when $120 is already spent, while a charge is in flight. What must happen, and what serializes the two?
- The code uses `BigDecimal` with `equals` in one place and `double` in a pricing rule. What goes wrong? What representation do you use?
- A colleague replaces the J1 body with a `@Modifying` JPQL conditional update, then reads `budget.getSpent()` from the entity loaded earlier in the same transaction to build the response. What does the response contain?

**J7. [Staff] The hot pro.** A national franchise account with one shared budget is matched in every metro. During a TV campaign it receives 300 contact attempts in one second. What is the throughput ceiling of a single budget row, what do the other 299 requests experience, and what would you change — and what would you deliberately not build?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. The conditional update.** Write the single SQL statement that charges a lead only if the budget allows it.
- Explain precisely why it is correct on PostgreSQL at `READ COMMITTED` when two transactions run it concurrently.
- Zero rows affected can mean more than one thing. How do you tell them apart?
- Which index does it use, and why do you not need any other?

**K2. Never charge twice.** Three sources of duplicates: the customer double-taps "contact", the mobile client retries after a timeout, and the event pipeline redelivers. Design the uniqueness rule and the order of statements in the charge transaction. What happens when two identical requests arrive concurrently and the first one is rolled back for lack of budget?

**K3. Refunds.**
- A lead charged last week is refunded today. Which budget changes?
- The support tool submits the same refund twice. Two different partial refunds are submitted concurrently and together exceed the lead price. A refund and a new charge for the same pro commit at the same moment. Handle all three.
- Is there a deadlock risk between the charge and refund transactions? Argue from lock order.
- A downstream invoicing consumer receives `LeadRefunded` before `LeadCharged`. What does it do?

**K4. Period-keyed budgets.** Design the schema in which each week is its own row.
- Who creates the row for a new week, and how do concurrent first charges of the week avoid a duplicate-key error or a lost charge?
- How is the period computed for a pro in Honolulu versus one in New York? What about daylight-saving changes, and a pro who changes time zone mid-week?
- What does a mid-week limit change touch?

**K5. Stale eligibility.** The matching path reads budget remaining from a cache fed by events.
- Enumerate the sources of staleness and their magnitudes.
- A pro has $9 left and their categories price leads between $8 and $40. Should they be in the index?
- Which metric tells you staleness has become a business problem?

**K6. Budget events out of order.** The cache updater consumes `BudgetChanged` events keyed by `pro_id`. After a consumer redeploy, some pros show more remaining budget than they have. Explain how, and design the event and the update so that order does not matter — including across the week boundary.

**K7. Isolation levels.** For the unmodified J1 code, state whether overspend can occur, and what the application observes, under each of: PostgreSQL `READ COMMITTED`, PostgreSQL `REPEATABLE READ`, PostgreSQL `SERIALIZABLE`, MySQL InnoDB `REPEATABLE READ`, MySQL `SERIALIZABLE`. Then answer the same for your conditional update from K1. Which level do you run in production and why?

**K8. [Staff] Proving the money is right.** Finance asks you to prove that no pro was overcharged last quarter.
- What is the source of truth and what is derived?
- Write the reconciliation query.
- What do you do when it finds a mismatch, and what are the only ways a mismatch can arise in your design?
- Which invariants do you enforce in the database itself rather than in code?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Fixes J1 with `synchronized` or a distributed lock; resets budgets with a cron `UPDATE`; `join()` with no timeout; treats the match-time budget check as the guarantee |
| Senior | Atomic conditional update with correct `READ COMMITTED` reasoning; unique key plus statement ordering for idempotent charging; bounded fan-out with optional signals and real deadlines; period-keyed budget rows; clean filter chain with reasons |
| Staff | All of the above plus: says "no sharding" and defends it; chooses and bounds a policy for exhausted-at-contact; pacing and soft caps placed in the right component; reconciliation with ledger as truth; refuses to over-engineer the hot pro; isolation-level table correct for both engines |
