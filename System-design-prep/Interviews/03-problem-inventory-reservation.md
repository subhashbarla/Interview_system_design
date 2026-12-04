# 03 — Problem: Dark-Store Inventory Reservation (Blinkit)

**Self-test sheet. No answers here.** Reference guide: `03-solution-inventory-reservation.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** lost updates and optimistic-versus-pessimistic locking on hot rows, multi-SKU cart deadlocks, HikariCP exhaustion caused by lock waits (and the timeout hierarchy that prevents it), Kafka hot keys with skewed lag.
**Patterns under test:** Strategy (allocation policy), reservation with TTL.
**Owned elsewhere (do not go deep here):** outbox and dual-write (topic 01), idempotency keys (topic 02), saga compensation across payment and rider (topic 04), gap-lock deadlocks in MySQL (topic 07).

---

## 1. Business and scale context

### Problem statement

You own the **Inventory Service** for a 10-minute grocery delivery business. Each dark store is a small warehouse serving a 2–3 km radius. A customer's cart is always fulfilled from exactly one store. Your service answers "is this in stock?" for browsing, and at checkout it must **reserve** every line of the cart so that two customers are never promised the same last packet of milk. A reservation is held while the customer pays; it is confirmed on payment success and released on failure, cancellation, or timeout.

Reservation lifecycle:

```
            +--> CONFIRMED --> FULFILLED (picked and dispatched)
HELD -------+
            +--> RELEASED (payment failed / customer cancelled)
            +--> EXPIRED  (TTL elapsed, stock returned)
```

### Scale

| Metric | Value |
|---|---|
| Dark stores | 1,000 |
| SKUs per store | about 7,000 |
| Inventory rows | 1,000 x 7,000 = 7 million (about 200 bytes each: 1.4 GB) |
| Daily active users | 10 million |
| Orders per day | 2 million, average 8 lines each = 16 million reserved lines/day |
| Checkout attempts, normal evening peak | 400/s (about 3,200 inventory row updates/s) |
| Checkout attempts, flash-deal spike | up to 8,000/s for 10–20 seconds |
| Availability reads (browse, cart) | peak 50,000/s |
| Busiest stores | about 3 orders/s each; top 2% of stores carry about 12% of volume |
| Inventory events (reserve, confirm, release, restock, adjust) | about 40 million/day, average 460/s, peak 5,000/s, about 0.5 KB each |
| Reservation storage, 5 years | 16M lines x 300 B x 365 x 5 = about 8.8 TB |
| Stock-movement ledger, 5 years | 40M x 0.5 KB x 365 x 5 = about 36 TB |

Observe before you start: the hot data set is 1.4 GB. This is not a storage problem.

### Functional requirements

1. Reserve all lines of a cart at checkout, atomically, with a hold that expires (default 5 minutes).
2. Confirm, release, and expire reservations; return stock on release and expiry.
3. Allocation behaviour differs by store and category: all-or-nothing, partial fill above a threshold, or substitution offers.
4. Serve availability for browsing with low latency.
5. Accept restocks and manual adjustments (damage, cycle counts) from the warehouse system.
6. Publish every stock change so that the availability cache, search index, and replenishment systems stay current.

### Non-functional requirements

1. **No oversell**: the sum of held and confirmed quantities never exceeds on-hand stock.
2. Reservation latency p99 under 200 ms; availability read p99 under 30 ms.
3. Availability 99.95% for checkout. A problem with one SKU or one store must not take down checkout for others.
4. Availability shown to customers is at most 2 seconds stale in normal operation.
5. Expired holds return to stock within 10 seconds of expiry.

---

## 2. Architecture and scale pressure tests

**A1. To shard or not.** The inventory table is 1.4 GB. Do you shard it? If yes, why and by what key; if no, what is your scaling limit? What property of the business makes one particular shard key unusually safe?

**A2. Where does the truth live?** A teammate proposes keeping stock counters only in Redis and decrementing with a Lua script: "it does 100,000 operations a second and removes all the locking problems." Evaluate. What exactly can go wrong, and what role, if any, should Redis have?

**A3. Stale availability.** Browsing reads come from a cache fed by events. Describe the two directions of staleness (shows in stock when it is not; shows out of stock when it is). Which is worse for this business, and how do you bias the system?

**A4. Oversell versus undersell.** The database cell for a city is unavailable for 90 seconds at 8 pm. Do you keep accepting orders? Now a harder version: the database is fine, but the shelf does not match the system (shrinkage, mis-picks). What does that imply about how strict the reservation system needs to be, and what must exist downstream?

**A5. Single points of failure.** Name every component whose failure stops checkout or silently corrupts availability. One of them fails without any error and slowly makes every product in every store appear out of stock. Which, and how do you detect it?

**A6. When to reserve, and for how long.** Compare reserving at add-to-cart, at checkout start, and at payment success. Pick one. Then pick a TTL and defend it. How do you stop a bot from holding all the stock of a deal item with repeated unpaid checkouts?

**A7. [Staff] The row is the bottleneck.** One `(store, sku)` row can only be updated by one transaction at a time. If a single row must sustain more reservations per second than `1 / lock-hold-time`, what are your structural options? Compare at least three and say which you would actually build for this business.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Lost update.** The first version of the service:

```java
@Transactional
public void reserve(int storeId, long skuId, int qty) {
    Inventory inv = inventoryRepo.findById(new InventoryId(storeId, skuId)).orElseThrow();
    if (inv.getOnHand() - inv.getReserved() < qty) {
        throw new InsufficientStockException(skuId);
    }
    inv.setReserved(inv.getReserved() + qty);
    inventoryRepo.save(inv);
}
```

There is no `@Version` column. Pickers report that the last unit of popular items is regularly promised to two customers.
- Show the interleaving. Which SQL statements run, and why does `@Transactional` not prevent it?
- Does it still happen at `REPEATABLE READ` on PostgreSQL? On MySQL/InnoDB at its default isolation level? Explain the difference.
- Give four distinct fixes, and state which you choose for a single-SKU reservation and why.

**J2. Optimistic locking under contention.** Someone adds `@Version` and `@Retryable(maxAttempts = 3)` and oversells stop. Three weeks later a "1 kg onions for Rs 1" deal launches. 85% of checkouts containing the deal item fail with `ObjectOptimisticLockingFailureException` while stock is still available, and database CPU triples.
- Explain with arithmetic why optimistic locking collapses here.
- An 8-line cart contains the deal item and seven ordinary items. What is wasted on each failed attempt?
- When is optimistic locking the right tool? State the rule you would give a junior engineer.

**J3. Pool exhaustion from lock waits.** The service is switched to `SELECT ... FOR UPDATE`. Each pod has HikariCP `maximumPoolSize=20`; 40 pods. The reservation transaction is entirely local SQL — no remote calls — and takes about 25 ms. The onion deal is pushed to all users at 8:00:00 pm. About 100 popular stores each receive roughly 80 checkout attempts per second containing the deal item. By 8:00:02, checkout is failing for **every store in the country**, including stores with no deal, with `Connection is not available, request timed out after 30000ms`.
- Give the full causal chain with numbers.
- In topic 01 the same exception was caused by a remote call inside a transaction. How do you tell the two apart in production, using HikariCP metrics and `pg_stat_activity`?
- Why does raising the pool size make this worse?
- Give the mitigation you can ship in minutes and the design changes that follow.

**J4. The timeout hierarchy.** You have these knobs: PostgreSQL `lock_timeout`, `statement_timeout`, `idle_in_transaction_session_timeout`; Spring `@Transactional(timeout=...)`; HikariCP `connectionTimeout`; the HTTP deadline of the calling service.
- Assign a value to each and state the ordering rule that the values must satisfy.
- A statement locks 8 rows. How long can it wait in total with `lock_timeout = 250ms`?
- What does `@Transactional(timeout = 2)` actually enforce, and what does it not?
- What exception does the application see for each timeout, and which of them are safe to retry automatically?
- The service connects through PgBouncer in transaction-pooling mode. Why is `SET lock_timeout = ...` on connection checkout the wrong way to apply these, and what is the right way?

**J5. Allocation policy.** Requirements: groceries are all-or-nothing per line; for some categories a cart may proceed if at least 80% of lines are fully available; some stores offer substitutions instead of rejecting. Next quarter: allocate from the lot closest to expiry first.
- Design this with the Strategy pattern. Show the interface and one implementation.
- The policy runs while row locks are held. What rule does that impose on policy implementations?
- How is the policy selected, and how would you test it?

**J6. Expiry sweeper.** Expiry is implemented as a `@Scheduled` method that loads all `HELD` reservations past their `expires_at`, and for each one updates the reservation and returns stock, all in one `@Transactional` method. It runs on every pod.
- List everything wrong with this under load.
- Rewrite the approach: batch selection, concurrency between pods, transaction size, lock ordering.
- Why is "Redis key with a TTL and a keyspace notification" not an acceptable expiry mechanism?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Multi-SKU deadlock.** Cart A is `[milk, bread]`; cart B is `[bread, milk]`. The code locks rows in cart order.
- Walk through the deadlock. What does PostgreSQL do, after how long, and what error does the victim receive? How does InnoDB differ in detection time, victim selection, and error?
- Why are deadlocks expensive even though the database resolves them automatically? Tie it to J3.
- Show the fix in SQL. Why is a single multi-row `UPDATE ... WHERE sku_id IN (...)` not a guaranteed fix?
- How should the application treat the victim's error?

**K2. The deadlocks that remain.** After sorting cart lines, deadlocks drop by 95% but do not reach zero. Name at least four other code paths or database mechanisms in this system that can still form a lock cycle with checkout. How do you find them, and what single rule eliminates the class?

**K3. Choosing the lock.** For each of the following, choose between a plain conditional `UPDATE`, `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `NOWAIT`, and `SKIP LOCKED`, and justify:
- single-SKU reservation;
- multi-SKU cart needing an allocation decision;
- the expiry sweeper;
- a flash-deal item where waiting is pointless.

Also: what does `FOR UPDATE` block that `FOR NO KEY UPDATE` does not, and why does that matter with a foreign key from `reservation_line` to `inventory`? On InnoDB, what happens when the `WHERE` clause of a locking statement has no usable index?

**K4. Expiry versus payment race.** A reservation expires at 20:05:00.000. The payment success callback arrives at 20:05:00.050 while the sweeper is processing that reservation.
- Write the SQL that makes exactly one of them win.
- If expiry wins, the customer has paid for stock that was released. What now?
- Which clock decides expiry, and why?

**K5. Hot key and skewed lag.** Stock events go to `inventory.events`, 64 partitions, keyed by `store_id`. The availability-cache consumer processes about 200 events/s per partition. During the deal, three of the hot stores hash to partition 17, each producing about 150 events/s on top of the partition's normal 78/s. The lag dashboard shows "average lag per partition: 9,000 — healthy". Customers of those three stores see items as available that sold out 20 minutes ago.
- Compute the lag growth rate, the lag after a 30-minute spike, and the time to drain afterwards.
- Why did the dashboard not alert? What should be measured instead?
- Why does adding consumers not help? Why does adding partitions not help, and what does it break?

**K6. Fixing the hot key.**
- What is the narrowest key that preserves the ordering consumers actually need? What does that do to the skew?
- Compare: finer key, salted key, dedicated partitions for known-hot stores via a custom partitioner, parallel processing within a partition, and coalescing within a batch.
- What must be in the event for coalescing and for re-keying to be safe?
- [Staff] You decide to change the key on a live topic with a dozen consumer groups. Describe the migration.

**K7. [Staff] Counter drift.** After six months, an audit finds 0.3% of inventory rows where `reserved` does not equal the sum of quantities in live reservations. Nobody can say when each drifted.
- What classes of bug produce this?
- Redesign so that drift is detectable within minutes and repairable.
- How does the system reconcile with physical cycle counts from the warehouse, and what happens when a count reveals fewer units than are currently reserved?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Use `@Transactional`" as the fix for lost updates; "use optimistic locking" everywhere; fixes pool exhaustion by enlarging the pool; "add partitions" for the hot key |
| Senior | Correct interleavings; conditional update or ordered pessimistic locking with justification; lock ordering for carts; explicit timeout values in the right order; per-partition lag and a finer key |
| Staff | All of the above plus: finds the non-obvious lock cycles (sweeper, restock, foreign keys); isolates flash traffic so one SKU cannot take down checkout; admission gate in front of the row; ledger-plus-invariant design for drift; states plainly that physical stock never matches the system and designs the downstream for it |
