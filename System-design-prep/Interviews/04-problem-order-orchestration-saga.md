# 04 — Problem: Order Orchestration Across Restaurant, Rider, and Payment (Zomato)

**Self-test sheet. No answers here.** Reference guide: `04-solution-order-orchestration-saga.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** thread pool starvation (`@Async` defaults, `CompletableFuture` common pool, nested blocking), saga compensation and recovery (versus 2PC), Kafka poison pills, consumer lag at dinner peak with retry topics and ordering.
**Patterns under test:** Saga (orchestration versus choreography), State, Chain of Responsibility.
**Owned elsewhere (cross-reference only):** outbox and dual-write, rebalance storms, HikariCP exhaustion (topic 01); payment idempotency keys and circuit breakers (topic 02); hot partition keys (topics 03, 07); 2PC internals (topic 08).

---

## 1. Business and scale context

### Problem statement

You own the **Order Service** of a food-delivery marketplace. Placing an order is not one transaction: it touches the promo service, a payment gateway, a restaurant (a human tapping "Accept" on a tablet), and rider dispatch. Each is a separate system with its own database, and two of them involve people who take minutes to respond. Your service must drive an order from "user tapped Place Order" to "confirmed with a rider", and when any step fails or times out it must leave no money held, no restaurant cooking food nobody will collect, and no promo code burned.

Happy path:

```
validate -> reserve promo -> authorize payment -> restaurant accepts -> capture payment -> assign rider -> CONFIRMED
```

### Scale

| Metric | Value |
|---|---|
| Daily active users | 20 million |
| Restaurants live at dinner | 300,000 |
| Riders online at dinner peak | 400,000 |
| Orders per day | 3 million (average 35/s) |
| Dinner window (19:30–22:00) | 40% of orders: 1.2M / 9,000 s = 133/s sustained, **400/s** in the worst minutes |
| Saga messages per order (commands + replies + public events) | about 20 |
| Messages per day | 60 million (average 700/s, peak 400 x 20 = 8,000/s) |
| Order status reads | peak 30,000/s (tracking screen polling) |
| Order + items + saga log per order | about 6 KB |
| Order storage, 5 years | 3M x 365 x 5 = 5.5 billion orders x 6 KB = about 33 TB before replication |
| Event storage, 5 years | 60M x 1 KB x 365 x 5 = about 110 TB before replication |
| Sagas waiting on a restaurant at peak | 400/s x up to 180 s = up to 72,000 concurrent timers |

### Functional requirements

1. Validate an order: restaurant open, items in stock, address serviceable, promo eligible, fraud and order limits, price unchanged since the cart was shown.
2. Run the multi-step workflow above; on failure or timeout, undo what was done.
3. Restaurant has 180 seconds to accept. Rider assignment may take up to 10 minutes.
4. Expose order status to the user in near real time.
5. Notify user, restaurant, and rider at each milestone.

### Non-functional requirements

1. `POST /orders` p99 under 400 ms (validation plus durable acceptance; the rest is asynchronous).
2. Availability 99.95% for order placement during dinner peak.
3. **No stuck orders**: every order reaches a terminal state or an operator queue. No authorization left held for more than 15 minutes after a failed order.
4. A restaurant sees a new order on its tablet within 2 seconds of payment authorization, p99.
5. No step is executed twice with effect (no double capture, no duplicate kitchen ticket).

---

## 2. Architecture and scale pressure tests

**A1. Orchestration versus choreography.** Sketch both designs for this workflow. Which do you choose and why? Name one workflow in this company where you would choose the other.

**A2. Saga versus two-phase commit.** An engineer proposes XA transactions "so we get real atomicity." Give the specific reasons 2PC cannot work here. Then say what the saga gives up in exchange, in ACID terms.

**A3. Step classification.** Classify each step of the happy path as compensable, pivot, or retriable. Where is the point of no return, and why there? What does "failure" mean after it?

**A4. The orchestrator as a single point of failure.** Where does saga state live? What happens when an orchestrator pod dies (a) after sending `AuthorizePayment` but before the reply arrives, and (b) after receiving the reply but before committing? How do you scale the orchestrator to 400 new sagas per second?

**A5. Durable timers.** Up to 72,000 sagas are waiting on restaurants at once, each with its own deadline. Why is `ScheduledExecutorService` wrong? Design the timeout mechanism, including the index. Would you buy a workflow engine instead?

**A6. Consistency versus availability; latency versus throughput.** The payment gateway has a partial outage at 20:30. Do you reject orders, queue them, or fall back to cash on delivery? What does `POST /orders` return and when — after validation, after authorization, or after restaurant acceptance — and what does each choice cost?

**A7. [Staff] Rain at 20:45.** Rider supply in one city halves while demand rises 30%. Thousands of sagas are past the point of no return and stuck on rider assignment. What is the business outcome for each, what does the system do automatically, and what do you stop accepting upstream?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. `@Async` with defaults.** Notifications are sent like this, with `@EnableAsync` and no executor configuration:

```java
@Async
public void sendOrderPlacedSms(Order order) {
    smsClient.send(order.getUserPhone(), template(order));   // usually 150 ms
}
```

At dinner the SMS provider slows to 2 seconds. Users receive "order placed" texts 20 minutes late, heap climbs steadily, and a pod is OOM-killed. CPU never exceeds 10%.
- What executor does Spring Boot give you by default, and what are its exact limits? What would plain Spring (no Boot) give you instead?
- Do the arithmetic for throughput and queue growth at 133 notifications/s.
- Why did raising `max-size` to 200 change nothing?
- The same class calls `this.sendOrderPlacedSms(order)` from another method. What happens?
- What happens to an exception thrown inside the method?

**J2. The common pool.** Validation fans out:

```java
var restaurant = CompletableFuture.supplyAsync(() -> restaurantClient.status(restaurantId));
var menu       = CompletableFuture.supplyAsync(() -> menuClient.availability(items));
var fraud      = CompletableFuture.supplyAsync(() -> fraudClient.score(userId, total));
return merge(restaurant.join(), menu.join(), fraud.join());
```

Pods have a 4-CPU limit. The fraud service slows from 40 ms to 4 s. Within seconds, `POST /orders` p99 goes from 200 ms to 10+ seconds for every user, including the restaurant and menu calls that are healthy. A report-export endpoint that uses `parallelStream()` also hangs.
- Which pool do these tasks run on, how many threads does it have here, and who else shares it?
- What changes if the pod has a 2-CPU limit? (This one surprises people.)
- Explain the full causal chain and why CPU is idle.
- Fix it properly.

**J3. Nested blocking on one pool.** After J2, someone creates a single shared `ThreadPoolExecutor` (16 threads, queue 1,000) and runs **both** the per-order validation task and its three sub-checks on it; the parent calls `join()` on its children. In load tests at 20 concurrent orders the service stops completely: zero throughput, zero CPU, no errors, queue depth frozen at a non-zero number.
- Explain what the thread dump shows and why it never recovers.
- Why does the same shape sometimes survive on a `ForkJoinPool`?
- Give three different fixes.

**J4. Pool design.** Design the executors for this service.
- How many pools, and what goes on each?
- How do you size threads and queue for the fraud check at 400 requests/s and 120 ms p99? Why is a large queue dangerous?
- `corePoolSize=8, maxPoolSize=64, queueCapacity=1000`: at what point does the 9th thread start?
- Which rejection policy for which pool, and what are the traps of `CallerRunsPolicy`?
- Which metrics and alerts?
- [Staff] With virtual threads, which of these answers change and which do not?

**J5. Chain of Responsibility.** Validation today is one 600-line method with six checks, and three teams (menu, promotions, risk) all edit it.
- Redesign it as a chain. Show the handler contract and one handler.
- In what order do the handlers run, and why?
- Short-circuit on first failure, or collect all failures? Who decides?
- How is this different from a list of Strategy objects? When is a chain the wrong tool?

**J6. State.** The saga receives replies and timeouts in any order: a restaurant "accepted" reply for a saga that is already compensating, a duplicate success, a timeout for a step that just completed.
- Model the saga as a state machine. What are its states and its inputs?
- Show how the State pattern keeps "what do I do with this input right now?" out of the orchestrator.
- How does the order status shown to the user relate to the saga state, and why must they not be the same field?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Saga state persistence and recovery.** Design the tables for saga state. Show how "record that step N succeeded" and "send the command for step N+1" are made atomic. A pod crashes at each of these points — after commit but before the command is published; after the participant acted but before its reply is consumed; while processing the reply. What happens in each case, and what must every participant guarantee for this to be safe?

**K2. Compensation ordering and failure.** The restaurant rejects the order after promo reservation and payment authorization succeeded.
- In what order do compensations run, and does the order matter?
- The step that failed timed out rather than replied "no". Do you compensate it?
- `VoidAuthorization` arrives at the payment service **before** the `AuthorizePayment` it compensates (the original was delayed on a retry). What must the participant do?
- The refund/void call fails five times. What now? What does the user see?

**K3. Timeout versus late reply.** The restaurant taps Accept at 2:59.8; the deadline sweeper fires at 3:00.0. Both reach the database within the same few milliseconds.
- What decides the winner, and what happens in each ordering?
- In the "timeout wins" ordering the kitchen may already be cooking. How do you design the deadline so this is rare?

**K4. Saga isolation anomalies.** Sagas have no isolation. Give a concrete example in this system of a lost update, a dirty read, and a stale read caused by interleaved sagas, and the countermeasure for each.

**K5. Poison pill: deserialization.** The restaurant platform deploys a change adding a new enum value `PARTIALLY_ACCEPTED` to its reply schema. Your orchestrator's consumer on `order-saga.replies` starts logging the same deserialization exception thousands of times per second. Lag on 1 of 24 partitions grows without bound; the other 23 are healthy.
- Why does the consumer loop forever, and why can your listener's `try/catch` not help?
- Which sagas are affected? What happens to them while the partition is stuck?
- Show the Spring Kafka configuration that prevents this.
- During the incident, before you can deploy, how do you unblock the partition?
- [Staff] What process change stops this from recurring?

**K6. Poison pill: handler failure.** A different message deserializes fine but makes the handler throw a `NullPointerException` every time.
- With Spring Kafka's default error handling and no configuration, what happens to this record? Why is that dangerous for a saga?
- Someone "fixes" it with unlimited retries. What happens now?
- Design the retry policy: which exceptions retry, how long, where failed messages go, and what the dead-letter record must carry.
- [Staff] A bad deploy makes **every** message fail. What should the error handling do then?

**K7. Retry topics and ordering.** A teammate adds `@RetryableTopic` to every listener "for resilience".
- How do non-blocking retries work mechanically?
- Show a concrete sequence where this corrupts state for a rider-status consumer.
- Which consumers in this system may use non-blocking retries, which must use blocking retries, and what makes the orchestrator itself tolerant of reordering?
- What does a retry-topic chain do to total load during a 10-minute downstream outage?

**K8. Consumer lag at dinner peak.** The restaurant-gateway consumer reads `restaurant.commands` (12 partitions, one thread each) and pushes each order to the restaurant tablet with a synchronous call averaging 60 ms. Every evening from 19:45, restaurants complain that orders appear minutes late, and the acceptance-timeout cancellation rate climbs from 1% to 35%.
- Do the capacity arithmetic. How long into the peak until every order is delivered after its deadline?
- Why does the cancellation rate make the lag worse rather than better?
- Give fixes at four levels: consumer throughput, message design, saga design, and admission control.
- You want to go from 12 to 48 partitions. What breaks, and when do you do it?
- [Staff] What should the acceptance deadline be measured from?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Says "use a saga" without classifying steps; fixes starvation by adding threads; proposes 2PC or "just retry forever"; believes a `try/catch` in the listener handles a poison pill |
| Senior | Correct executor defaults and arithmetic; separate pools per dependency with bounded queues; persisted saga state with idempotent participants; `ErrorHandlingDeserializer` plus dead-letter topic; knows non-blocking retries reorder |
| Staff | All of the above plus: pivot placement defended in money terms; compensation-before-action and timeout-as-unknown handled; deadline authority placed at the participant; identifies the lag-timeout-reorder feedback loop and breaks it with admission control and message expiry; error handling that stops rather than dead-letters a whole topic |
