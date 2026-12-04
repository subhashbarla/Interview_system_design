# 07 — Problem: Flash-Sale Checkout and Order Pipeline (Amazon)

**Self-test sheet. No answers here.** Reference guide: `07-solution-flash-sale-checkout.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** cold JVMs and GC under reactive autoscaling (and the missing backpressure that makes it worse); MySQL index design, gap-lock deadlocks, and queue-table contention; Kafka hot-key partitions; lag-driven autoscaling that causes its own rebalances.
**Patterns under test:** Chain of Responsibility, Factory, Transactional Outbox at scale.
**Owned elsewhere (cross-reference, do not re-derive):** outbox basics and rebalance-storm mechanics (01), idempotency keys and payment (02), inventory row locking (03), saga compensation and poison pills (04), cache stampede and bulkheads (06).

---

## 1. Business and scale context

### Problem statement

You own **Checkout** and the **Order Pipeline** for a Prime-Day-style event. Lightning deals open at published times: a fixed quantity at a deep discount, one per customer. At the opening second, millions of shoppers press "Place order". Checkout must admit only as many as it can serve, never sell more than the deal quantity, never let one customer buy twice, persist the order, and publish it. The pipeline behind it authorizes payment, routes the order to the right fulfillment channel (Amazon warehouse, seller-shipped, digital delivery, locker pickup), and notifies the customer.

Inventory reservation is another team's service (scenario 03). Payment authorization is another team's service (scenario 02). You call both.

### Scale

| Metric | Value |
|---|---|
| Shoppers active on event day | 120 million |
| "Place order" attempts, peak (first 60 s of the top deals) | 80,000/s |
| Orders accepted, design peak | 25,000/s (normal-day peak: 3,000/s) |
| Orders on event day | 150 million (average 1,736/s); normal day 50 million (579/s) |
| Hottest single deal | 3 million units; 200,000 attempts/s in the first 10 s; sells 15,000 units/s at peak |
| Order size | 1.5 KB header + 2.2 items x 0.7 KB = about 3 KB |
| Events per order over its life | about 6, 1 KB each |
| Event rate at peak | 25,000 x 2 at placement = 50,000/s = 50 MB/s |
| Order storage, 5 years | 50M x 3 KB = 150 GB/day x 365 x 5 = about 274 TB before replication |
| Event storage, 5 years | 50M x 6 x 1 KB = 300 GB/day x 365 x 5 = about 548 TB before replication |
| Order store | MySQL 8 (InnoDB), 256 logical shards on 32 clusters; 25,000 / 32 = about 780 order transactions/s per cluster at peak |

### Functional requirements

1. Place an order for a deal item: validate, enforce one-per-customer, reserve stock, persist, respond.
2. Retried requests (double-tap, client timeout) must not create a second order.
3. Publish order events; payment authorization and fulfillment routing happen asynchronously.
4. Route each order line to a fulfillment channel; new channels are added a few times a year.
5. "Your Orders" page: a customer's most recent orders, filterable by status, paginated.

### Non-functional requirements

1. Accepted checkout p99 under 300 ms; a rejected attempt (sold out, shed) answered in under 50 ms.
2. Zero oversell; zero duplicate orders.
3. Under overload the system serves its design capacity and rejects the rest quickly. Throughput must not collapse.
4. Payment authorization starts within 3 minutes of order acceptance even at peak.
5. Normal (non-deal) orders must not be starved by deal traffic.

---

## 2. Architecture and scale pressure tests

**A1. What is synchronous?** At 80,000 attempts/s you cannot do everything before responding. Which steps must complete before you tell the customer "order placed", and which move behind Kafka? Defend the choice for inventory reservation and for payment authorization specifically.

**A2. Admission.** Only 3 million units exist, and only 25,000 orders/s fit through the pipeline. Where do you turn away the other 55,000 attempts/s, and with what data structure? If that component loses state in a failover, do you oversell? Why or why not?

**A3. Sharding the order store.** Compare `customer_id`, `order_id`, and `seller_id` as the shard key. Which dimension is actually hot during a flash sale, and does it land on the order store at all?

**A4. Bottlenecks and single points of failure.** The deal's remaining-stock counter is one Redis key taking 200,000 operations/s. Why is that a problem on Redis Cluster, and how do you fix it without giving up the "never admit more than stock" property? Then name the other components on the checkout and publish paths whose failure stops orders or events.

**A5. Consistency versus availability.** For each of these, say which side you choose and what the customer sees when it goes wrong: admission counter, inventory reservation, one-per-customer limit, order status on the "Your Orders" page, payment authorization.

**A6. Latency versus throughput.** Product asks for the synchronous "payment authorized" answer back on the deal checkout page. Quantify what that does to capacity and to failure behaviour. What do you offer instead?

**A7. [Staff] Proving it before the day.** The event date is fixed and public. What do you do in the six weeks before it so that the answer to "will it hold?" is evidence rather than hope? Cover load testing, degradation levers, change control, and blast-radius reduction.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Cold pods.** Checkout runs 150 pods (4 vCPU, 6 GB heap, G1), with a CPU-based HorizontalPodAutoscaler targeting 60%. The deal opens. Within 30 seconds the autoscaler asks for 450 pods. As new pods become Ready, p99 latency on those pods is 4 seconds (old pods: 90 ms), errors rise, CPU on the new pods is pinned at 100%, and the autoscaler asks for 700. By the time latency recovers, the deal has sold out.
- Explain why a freshly started JVM is slow and CPU-hungry. Name the mechanisms, not just "warm-up".
- Add up the time from "traffic arrives" to "new pod is useful". Compare with how long the peak lasts.
- Why does the autoscaler over-shoot?
- Give the fixes at four layers: scheduling, load balancer, application, JVM. Which single one matters most for an event with a published start time?

**J2. GC under overload.** During the peak, old pods also degrade: young collections go from one every 10 seconds to one every second, pauses grow from 15 ms to 200 ms, old-generation occupancy climbs, and two pods hit multi-second full collections. Yet the GC log on other pods shows 20 ms pauses while requests on them stall for 300 ms.
- Explain the feedback loop between request latency and GC cost.
- Explain the pods whose GC log looks healthy.
- Why is autoscaling on memory utilisation useless for this service, and what does CPU-based scaling get wrong about GC?
- What do you change in the JVM, the container spec, and the application?

**J3. Backpressure.** Tomcat is at defaults (200 threads, `accept-count` 100, `max-connections` 8192). Clients time out after 5 seconds and retry. At 3x overload, pods are at 100% CPU and the success rate falls to 20% even though each pod could serve its normal throughput.
- Where are requests queueing, and why is useful throughput lower than capacity?
- Design the load-shedding and backpressure scheme end to end: edge, pod, and client.
- What is deadline propagation and where in the checkout path do you check it?
- Kafka sits behind checkout. Is that backpressure? What does it protect and what does it not?

**J4. Chain of Responsibility.** Checkout today is one 600-line method: validate cart, check deal window, check purchase limit, admit, reserve stock, persist. Normal checkout needs a different sequence (promotions, gift options, synchronous payment). A failure after stock was reserved sometimes leaks the reservation.
- Redesign as a Chain of Responsibility. Show the step interface and the chain runner.
- In what order do you put the steps and why?
- How do you undo side effects of earlier steps when a later one fails? What property must the undo have?
- How does this differ from Strategy, and from a servlet filter chain?

**J5. Factory.** The fulfillment consumer contains:

```java
switch (task.getFulfillmentType()) {
    case "FBA":      new WarehouseFulfillment(warehouseClient).fulfill(task); break;
    case "MERCHANT": new MerchantFulfillment(sellerClient).fulfill(task);     break;
    case "DIGITAL":  new DigitalFulfillment(licenseClient).fulfill(task);     break;
    default:         log.warn("unknown type {}", task.getFulfillmentType());
}
```

A new `LOCKER` type ships. The producer is deployed first.
- What happens to locker orders, and why is it worse than an exception?
- Redesign with a Factory wired by Spring. How do you make a missing handler a startup failure?
- "Isn't that just Strategy with a map?" Answer precisely.
- Some handlers need per-order mutable state. How does the factory produce those safely?

**J6. [Staff] Scaling into a wall.** The autoscaler takes checkout from 400 to 1,200 pods. Each pod holds a HikariCP pool of 4 connections to each of the 32 MySQL clusters. New pods crash-loop on startup and existing pods start failing queries.
- Do the arithmetic and name the limit that was hit.
- What other downstream limits does a tripled application tier hit?
- What is the general rule about autoscaling a stateless tier in front of stateful dependencies, and how do you encode it?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Index design.** The original table:

```sql
CREATE TABLE orders (
  order_id     BIGINT UNSIGNED PRIMARY KEY,
  customer_id  BIGINT UNSIGNED NOT NULL,
  status       VARCHAR(24) NOT NULL,
  total_minor  BIGINT NOT NULL,
  placed_at    DATETIME(3) NOT NULL,
  ...,
  KEY ix_customer (customer_id),
  KEY ix_status (status),
  KEY ix_placed (placed_at)
) ENGINE=InnoDB;
```

For each query, say what MySQL does with the indexes above, what `EXPLAIN` shows, and what index (or schema change) fixes it:
1. `WHERE customer_id = ? ORDER BY placed_at DESC LIMIT 10`
2. `WHERE customer_id = ? AND status IN ('SHIPPED','DELIVERED') ORDER BY placed_at DESC LIMIT 10`
3. `WHERE status = 'PENDING_PAYMENT' AND placed_at < ? ORDER BY placed_at LIMIT 500` (timeout sweeper)
4. Query 1 with `LIMIT 10 OFFSET 5000`
5. A seller dashboard: all orders containing this seller's items in the last hour

**K2. The cost of indexes on the write path.** Someone proposes adding covering indexes for every query above before the event.
- What is a covering index in InnoDB, and what does a secondary index entry already contain?
- What does each extra secondary index cost per insert at 780 transactions/s per cluster? Why are unique secondary indexes more expensive than non-unique ones?
- How would changing the primary key to `(customer_id, order_id)` change the picture? What do you give up?
- You suspect an index is unused. How do you remove it safely, and does making it invisible reduce write cost?

**K3. Gap-lock deadlocks.** One-per-customer enforcement, running at InnoDB's default `REPEATABLE READ`:

```java
@Transactional
public void recordPurchase(long customerId, long dealId, long orderId) {
    if (purchases.findForUpdate(customerId, dealId).isPresent()) {   // SELECT ... FOR UPDATE
        throw new PurchaseLimitExceededException();
    }
    purchases.insert(customerId, dealId, orderId);
}
```

At deal open, the error log fills with `Deadlock found when trying to get lock; try restarting transaction` — thousands per second, between **different** customers.
- Explain exactly which locks each transaction takes and why they deadlock. Why does a `FOR UPDATE` on a row that does not exist not protect you?
- Why is it worst in the first seconds of a brand-new deal?
- Give the correct implementation. Then discuss switching to `READ COMMITTED`: what changes, and what is the catch?
- What does InnoDB roll back on a deadlock versus on a lock-wait timeout versus on a duplicate-key error, and why does that matter for the Java code?
- How do you see these locks and deadlocks in a live system?

**K4. Queue-table contention.** Fulfillment tasks sit in a MySQL table. Forty workers each run:

```sql
START TRANSACTION;
SELECT * FROM fulfillment_task WHERE state = 'READY' ORDER BY created_at LIMIT 100 FOR UPDATE;
-- call the warehouse API for each task (about 2 s total)
UPDATE fulfillment_task SET state = 'DONE' WHERE task_id IN (...);
COMMIT;
```

- Symptom 1: total throughput equals one worker's, and inserts of new tasks fail with lock wait timeouts. Explain both.
- You add `SKIP LOCKED`. Throughput rises, but inserts still stall intermittently. Why?
- Symptom 2, two hours later: each claim query takes 800 ms although only a few thousand rows are `READY`. A reporting query has been running for three hours on the same server. Connect the two.
- Give the correct claim protocol, schema, index, isolation level, and cleanup strategy.

**K5. Outbox at scale.** Assume the basic outbox design from scenario 01. You now run it on 32 MySQL clusters with binlog-based change data capture.
- The capture process reads the binlog. Which writes on the server does it have to read through, and what does a bulk backfill on an unrelated table do to event latency?
- In scenario 01 a stalled connector endangered the primary's disk. What is the failure in the MySQL case when a connector is down for a long time, and what does it mean for how long you keep outbox rows?
- What does the choice of outbox primary key (random UUID, auto-increment, time-ordered id) do to insert performance?
- How does the connector survive a primary failover?
- [Staff] Someone suggests dropping the outbox table and capturing the `orders` table's row changes directly. Trade-offs?

**K6. Hot-key partitions.** The `inventory.reservations` topic (256 partitions) is keyed by `sku_id`. During the hottest deal, one partition receives 15,000 messages/s and the other 255 share 10,000. The inventory-ledger consumer handles 3,000 messages/s per partition.
- What happens to lag, and why does adding consumers do nothing?
- What else suffers besides that one consumer?
- Give four different remedies and say for each what ordering guarantee you keep or lose.
- How would you have detected the skew before the event? Which metrics show it during the event?

**K7. Lag and backpressure in the pipeline.** Checkout accepts 25,000 orders/s for five minutes. The payment-authorization consumer group can process 15,000/s because the payment provider rate-limits you.
- How large does the backlog get, what is the worst-case delay before a payment is attempted, and how long until the backlog is gone if traffic then drops to 5,000/s?
- The inventory reservation behind each order has a time-to-live. What is the constraint between that TTL and this lag, and what happens if it is violated?
- Kafka has no mechanism for a consumer to slow a producer. Where do you apply backpressure instead?
- How do you keep normal orders flowing while deal orders are backed up?

**K8. Autoscaling consumers on lag.** The payment-authorization group is scaled by KEDA on consumer lag: minimum 16 replicas, maximum 400, `lagThreshold` 1,000, default (eager) assignor, topic with 256 partitions. During the event the replica count saws between 40 and 400, lag grows faster than before autoscaling was introduced, and it oscillates for 20 minutes after traffic falls.
- Explain the feedback loop between lag-based scaling and rebalancing. (Storm mechanics are in scenario 01; focus on the autoscaler.)
- What is wrong with a maximum of 400 on this topic?
- Why does scaling on lag make things actively worse in the K7 situation and in the K6 situation?
- Does static membership help here? What does it cost on scale-down?
- Write down the scaling policy you would actually run for a scheduled event.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Autoscaling handles the spike"; fixes deadlocks by adding retries only; adds an index per query; believes `FOR UPDATE` on a missing row locks "the row"; scales consumers past the partition count |
| Senior | Explains JIT warm-up and pre-scaling with a time budget; bounded concurrency with fast rejection; correct composite index order and keyset pagination; explains gap versus insert-intention locks and replaces check-then-insert with a unique key; claim-then-process queue with `SKIP LOCKED`; recognises hot keys from per-partition lag |
| Staff | All of the above plus: admission as the system's backpressure point with a safe failure mode; latency–GC feedback loop and CFS throttling; autoscaling budgeted against downstream limits; purge lag as the cause of queue-table decay; binlog-retention consequences for the outbox; ties reservation TTL to pipeline lag; replaces reactive scaling with a schedule and proves it with a production-scale rehearsal |
