# 20 — Problem: Grocery Order Fulfilment with Shoppers (Instacart)

**Self-test sheet. No answers here.** Reference guide: `20-solution-grocery-fulfillment-shopper.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** concurrent edits to one order by customer and shopper (false conflicts and lost updates), long-polling thread exhaustion, stale availability data, out-of-order and offline-replayed shopper app events, pre-authorization headroom races.
**Patterns under test:** State (order and item lifecycle), Strategy (replacement policy).
**Owned elsewhere, cross-referenced only:** outbox and CDC (01), idempotency keys and unknown payment outcomes (02), hot-row inventory reservation and Kafka hot keys (03), saga compensation and poison pills (04), virtual threads in depth (06).

---

## 1. Business and scale context

### Problem statement

You own the **Order Fulfilment Service**. A customer places a grocery order of about 20 items from a retailer's store. A shopper accepts it, walks the store with a phone, and for each item reports: found, not found, replaced with something else, or weighed (produce and deli are priced by weight). Meanwhile the customer watches the order live and keeps editing it: removes items, adds items, approves or rejects a proposed replacement, changes replacement preferences.

Three things make this harder than a normal order pipeline:

1. **Two actors mutate the same order at the same time**, at high frequency, on different items.
2. **The shopper's phone is often offline** (basements, freezers, steel shelving). The app queues events locally and uploads them in a batch minutes later, after the customer has continued to edit against the server's stale view.
3. **Nobody knows the true inventory.** Retailers send a feed every few hours at best. The shelf is the only source of truth, and you learn it one shopper observation at a time.

Order lifecycle: `PLACED -> ASSIGNED -> SHOPPING -> CHECKOUT -> DELIVERING -> DELIVERED`, with `CANCELLED` from the early states.
Item lifecycle: `PENDING -> FOUND`, or `PENDING -> NEEDS_REPLACEMENT -> REPLACEMENT_PROPOSED -> REPLACED | REFUNDED`, or `PENDING -> REMOVED` (customer removed it).

### Scale

| Metric | Value |
|---|---|
| Orders per day | 800,000 average, 1.5 million on a peak day |
| Items per order | 20 |
| Events per order | about 75 (60 item events, 15 order-level) |
| Events per day (peak) | 1.5M x 75 = about 112 million |
| Peak hour share | 12% of the day: 180,000 orders/hour = 50 orders/s |
| Peak event rate | 180,000 x 75 / 3,600 = about 3,750 events/s; 3x bursts from offline replay = about 11,000/s |
| Orders being shopped concurrently at peak | 180,000/hour x 40 min shop time = about 120,000 |
| Customers watching live at peak | 60% of those = about 72,000 open long-poll requests |
| Stores x products with an availability record | 85,000 stores x 30,000 products = about 2.5 billion pairs |
| Shopper observations per day (peak) | 1.5M x 20 = 30 million |
| Order storage, 5 years | 800K x 365 x 5 = 1.46 billion orders x 11 KB (1 KB header + 20 x 0.5 KB items) = about 16 TB before replication |
| Change-log storage, 5 years | 800K x 75 x 0.5 KB = 30 GB/day = about 55 TB before replication |

### Functional requirements

1. Shopper reports item outcomes; customer edits the order until the shopper reaches the register.
2. Replacement handling follows the customer's per-item preference: refund, a specific pre-chosen item, shopper's best match, or "ask me" with a time limit.
3. The shopper app works with no connectivity and reconciles on reconnect.
4. The customer sees changes live (target under 2 seconds when both sides are online).
5. The customer's card is pre-authorized at placement; the final charge reflects weights, replacements, refunds and removals.
6. Every shopper observation feeds the availability model for that store and product.

### Non-functional requirements

1. Command and event apply latency p99 under 150 ms (per event).
2. A customer edit to one item must not fail because the shopper touched a different item.
3. No event from the shopper app is ever lost, and none is applied twice.
4. The stored order total always equals the sum of its item lines.
5. The amount captured never exceeds the amount authorized.
6. Shopping must continue through a backend outage of several minutes.

---

## 2. Architecture and scale pressure tests

**A1. Aggregate and sharding.** What is the unit of consistency: the order, the item, or the shopper's batch of orders? Choose a shard key and explain how you serve "this shopper's active orders", "this customer's history" and "all open orders in this store" without scatter-gather.

**A2. Availability without an inventory count.** Unlike a dark store (topic 03), you cannot reserve stock. Describe what the availability record contains, who writes each part of it, and how you use it at three moments: browsing, checkout, and while the shopper is in the aisle.

**A3. Live updates to the customer.** Compare long polling, server-sent events, WebSocket and mobile push for 72,000 concurrent watchers. Pick one for the live order screen, state the capacity per pod, and say what happens to it during a rolling deploy.

**A4. Offline-first protocol.** Design the contract between the shopper app and the server. What does the app decide locally, what does it queue, what must wait for the server? What does the server return for each uploaded event, and what must the app do with each kind of answer?

**A5. Single points of failure.** Walk the shopping path. For each of these, state the blast radius and the degraded behaviour: an order shard primary, the live-update notification bus, the availability service, the payment provider, and the fulfilment API itself being down for 10 minutes at peak. What happens in the first 60 seconds after the API recovers?

**A6. Consistency versus availability.** Which operations must be strongly consistent, which can be eventually consistent, and which must keep working while fully partitioned from the backend? Where is the one place you deliberately accept that the server's state is wrong for a while?

**A7. [Staff] Batches and reassignment.** A shopper carries three orders in one cart. Mid-shop they abandon the batch and a second shopper is assigned. Twenty minutes later the first shopper's phone reconnects and uploads 45 queued events. What must happen to those events and why? What state does the second shopper start from? What changes if the first shopper physically handed over the cart?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. False conflicts.** The first implementation models `Order` as a JPA aggregate with `@Version` and a cascaded `@OneToMany` list of items. Because a changed item does not bump the parent's version by default, the team added `LockModeType.OPTIMISTIC_FORCE_INCREMENT` on every item change. Customer edits now fail with "this order changed, please retry" constantly.
- A shopper produces an item event every 30 seconds. A customer reads the order, thinks for 15 seconds, and submits an edit. Estimate the fraction of customer edits rejected. Now estimate it with item-level versions.
- What happens when a 40-event offline batch lands in two seconds?
- Why was the force-increment added in the first place? What did it protect?

**J2. Lost update on the total.** To stop the conflicts, the team removed the order-level version:

```java
@Transactional
public void recordWeight(long orderId, int itemId, BigDecimal actualQty) {
    Order order = orderRepo.findById(orderId).orElseThrow();
    OrderItem item = order.item(itemId);
    item.setQtyFulfilled(actualQty);
    item.setLineTotal(item.getUnitPrice().multiply(actualQty));
    order.setEstimatedTotal(order.getItems().stream()
            .map(OrderItem::getLineTotal).reduce(BigDecimal.ZERO, BigDecimal::add));
}
```

Finance finds orders where the stored total does not equal the sum of the lines.
- Show the interleaving with a concurrent "customer removes item 9" at `READ COMMITTED`.
- Would `REPEATABLE READ` on PostgreSQL have caught it? At what cost?
- Give three fixes and choose one that also satisfies NFR 2.

**J3. Long polling on blocking threads.**

```java
@GetMapping("/v1/orders/{id}/changes")
public List<Change> changes(@PathVariable long id, @RequestParam long after) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 25_000;
    while (System.currentTimeMillis() < deadline) {
        List<Change> found = changeRepo.findAfter(id, after);
        if (!found.isEmpty()) return found;
        Thread.sleep(1_000);
    }
    return List.of();
}
```

Each pod has 200 Tomcat threads and a HikariCP pool of 20.
- At 2,400 watchers per pod, what fails first and how does it look from outside? What query load does this code generate fleet-wide?
- Rewrite it without holding a thread per watcher. Name the two bugs most rewrites contain (one loses a notification, one leaks memory).
- The change is committed on pod A; the watcher is parked on pod B. How does B find out? What guarantee does that channel need?
- A teammate says virtual threads make the original code fine. What is true and what is still wrong?

**J4. Two-level State machine.** Whether an item action is legal depends on the item's state **and** the order's state (no customer edits after `CHECKOUT`).
- Design the item state machine. Show the interface and one state.
- Shopper events and customer edits are both inputs, but they are not the same kind of thing. What is the difference, and how should the state machine treat a shopper's `Found` for an item the customer has already removed?
- Why is an enum-with-behaviour a reasonable implementation here when topic 01 used a class per state?

**J5. Strategy and the timeout race.** Replacement preference is per item: refund, specific item, best match, ask me.
- Design the Strategy interface. Which decisions belong to the policy and which to the state machine?
- For "ask me", the proposal expires after 3 minutes and a default applies. The customer taps Approve at 2:59.9 while the expiry job fires. How do you guarantee exactly one outcome?
- How do you schedule about 720,000 such expiries a day across many pods without firing any of them twice or losing them on a restart?

**J6. The batch upload endpoint.**

```java
@PostMapping("/v1/shopper/events:batch")
@Transactional
public void upload(@RequestBody ShopperBatch batch) {
    for (ShopperEvent e : batch.events()) {
        orderService.apply(e);        // throws on any illegal transition
    }
}
```

List everything wrong with this for a batch of 200 events spanning three orders. Cover at least: lock duration, what the customer experiences meanwhile, all-or-nothing semantics, an event that can never succeed, a client timeout followed by a retry, and the persistence context.

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Stale availability and the feed loader.** The retailer feed loader upserts availability rows in bulk every few hours. A stream consumer updates the same rows from shopper observations.
- A shopper reports "not found" at 14:05. The 14:10 feed load, built from a 13:00 retailer snapshot, sets the item back to in stock. Fix the data model so neither writer can overwrite newer information from the other.
- The loader and the consumer deadlock several times an hour. Why, and what are the fixes?
- The loader's multi-row upsert occasionally fails with "ON CONFLICT DO UPDATE command cannot affect row a second time". Why?

**K2. Item-level concurrency.** Write the exact SQL and contract for a customer command on one item. What does the client send, what does the server check, and what does the customer see on a conflict? Then fill in the outcome for each pair of simultaneous actions on the **same** item: (customer removes, shopper found), (customer approves replacement A, shopper changes proposal to B), (customer changes preference to refund, shopper reports not found).

**K3. Pre-authorization headroom race.** The card was authorized for 120.00. The order stands at 100.00. Simultaneously a replacement adds 15.00 and a weight adjustment adds 10.00. Each handler checks `total + delta <= authorized` and passes.
- Show why, and fix it.
- When the headroom really is exceeded, what should happen for a shopper-reported fact versus a customer-initiated add? Why are they different?
- Where does the call to the payment provider go, and why not in this transaction?

**K4. [Staff] Authorization lifecycle.** Cover: orders scheduled five days ahead, authorization expiry, weighted items that make the final amount unknowable in advance, raising an authorization mid-shop, the single capture at delivery, a tip changed the next day, and a refund for a missing item reported after delivery. Where is idempotency required, and what does the daily reconciliation compare?

**K5. Offline replay: duplicates, order, clocks.** A phone reconnects and uploads 60 queued events. The response is lost; the phone uploads them again. Its clock is 7 minutes fast.
- How is each event applied exactly once?
- What ordering can you rely on, and what must you never use device timestamps for?
- One event in the middle fails with a lock timeout. What do you return for it and for the events after it?
- One event is permanently invalid. What do you return, and what bug in the app are you protecting against?

**K6. Replay versus customer edits.** At 10:02, offline, the shopper puts item 5 in the cart. At 10:05 the customer removes item 5; the server, still seeing `PENDING`, accepts. At 10:20 the phone uploads. Who wins? Give the rule, the resulting states, what each person is told, and what changes if the same upload also contains "checked out at 10:15".

**K7. Out-of-order events downstream.** Order changes flow to Kafka, keyed by order id, and feed the availability consumer and others.
- A replayed "not found at 13:20" reaches the availability consumer after another shopper's "found at 13:50" for the same store and product. What must the consumer do, and what is the SQL?
- What should the partition key be for the availability stream, and what skew do you expect?
- Dashboards show "event lag" jumping to 40 minutes several times an hour although consumer lag in messages is flat. Explain and fix the metric.
- [Staff] An app release with a bug makes every phone re-upload its last 24 hours of events. Which parts of the system absorb it for free, which do not, and what do you put in place beforehand?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | One version on the whole order and "the client retries"; long poll with `Thread.sleep`; trusts device timestamps for ordering; treats availability like a stock counter; calls the payment provider inside the order transaction |
| Senior | Item-level versions with a clear story for cross-item invariants; `DeferredResult` with register-then-check and cleanup; per-event idempotent batch apply with per-event results; event-time guards on availability; atomic headroom check |
| Staff | All of the above plus: separates physical facts from requests and designs the conflict policy around that; fences reassigned shoppers; explains exactly what is lost when each dependency fails; designs replay storms and authorization shortfalls as normal operation, not exceptions |
