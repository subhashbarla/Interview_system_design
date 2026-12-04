# 01 — Problem: Trip Lifecycle and State Machine (Uber)

**Self-test sheet. No answers here.** Reference guide: `01-solution-trip-lifecycle.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** dual-write and the outbox, out-of-order and duplicate events, consumer rebalance storm (triggered by GC and slow handlers), HikariCP exhaustion and `@Transactional` traps.
**Patterns under test:** State, Transactional Outbox, Strategy.

---

## 1. Business and scale context

### Problem statement

You own the **Trip Service**: the system of record for a trip from the moment a rider requests it until it is completed or cancelled. Matching (which driver) and location ingestion are other teams' systems. Yours accepts commands from the rider app, the driver app, and the dispatch system, moves the trip through its lifecycle, and publishes every state change so that fare settlement, notifications, driver-state, fraud, and analytics can react.

Lifecycle:

```
REQUESTED -> DRIVER_ASSIGNED -> DRIVER_ARRIVED -> IN_PROGRESS -> COMPLETED
     \              \                 \
      +--------------+-----------------+--> CANCELLED (by rider, driver, or system)
```

### Scale

| Metric | Value |
|---|---|
| Daily active riders | 40 million |
| Drivers online at peak | 2 million |
| Trips per day | 30 million (average 350/s, peak 1,500/s) |
| State transitions per trip | about 10 |
| Transitions per day | 300 million (average 3,500/s, peak 15,000/s) |
| Trip reads (polling, status screens) | peak 60,000/s |
| Trip row size | about 2 KB |
| Event payload | about 1 KB |
| Trip storage, 5 years | 30M x 2 KB x 365 x 5 = about 110 TB before replication |
| Event storage, 5 years | 300M x 1 KB x 365 x 5 = about 550 TB before replication |

### Functional requirements

1. Create a trip; apply commands: assign driver, driver arrived, start, complete, cancel.
2. Reject illegal transitions; tolerate retried and late commands from flaky mobile networks.
3. Publish one event per committed transition to Kafka, keyed so downstream consumers can process a trip's events in order.
4. A trip has at most one driver; a driver has at most one active trip.
5. Cancellation fee depends on city, product, and how far the trip has progressed.

### Non-functional requirements

1. Command latency p99 under 150 ms; read latency p99 under 50 ms.
2. Availability 99.99% for command handling.
3. **No lost events and no phantom events**: an event exists if and only if the transition committed.
4. Event publication lag p99 under 1 second.
5. Fare settlement must never charge a trip twice.

---

## 2. Architecture and scale pressure tests

**A1. Sharding key.** You must shard the trip store. Compare `trip_id`, `rider_id`, and `city_id` as the shard key. For your choice, how do you serve "rider's trip history" and "driver's current trip" without scatter-gather?

**A2. Hot shards.** It is New Year's Eve. One city produces 12% of global trips for three hours. What happens under each shard key from A1? What do you do during the incident if you picked wrong?

**A3. One active trip per driver.** Dispatch has a bug and sends `AssignDriver` for the same driver on two different trips within 5 ms. The trips live on different shards. How do you guarantee the driver is assigned only one? Why does a unique index not solve it?

**A4. Single points of failure.** Walk the write path and the publish path. Name every component whose failure stops trips from progressing or stops events from flowing, and what the blast radius is. Pay particular attention to whatever moves data from the database into Kafka.

**A5. Consistency versus availability.** Which parts of this system must be consistent and which can be available-but-stale? A rider's status screen is served from a cache or replica — what anomaly can the rider see, and is it acceptable?

**A6. Latency versus throughput on the publish path.** You need `acks=all` durability and under 1 second publication lag at 15,000 events/s. Which producer and topic settings do you tune, and what do you give up with each?

**A7. [Staff] Region failure.** The region hosting a city's trips goes down mid-evening. Replication to the standby region is asynchronous. What state can be lost? How do in-flight trips continue? What is the source of truth after failover, and how do you reconcile when the old region returns?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Connection pool exhaustion.** Production code:

```java
@Transactional
public TripView assignDriver(long tripId, long driverId) {
    Trip trip = tripRepo.findById(tripId).orElseThrow();
    Eta eta = mapsClient.eta(driverId, trip.getPickup());   // HTTP call, usually 50 ms
    trip.assign(driverId, eta);
    return TripView.of(tripRepo.save(trip));
}
```

Each pod: Tomcat 200 threads, HikariCP `maximumPoolSize=20`, 400 requests/s. The maps service degrades to 3 seconds per call. Within a minute every endpoint on the pod — including ones that never call maps — fails with `Connection is not available, request timed out after 30000ms`, and Kubernetes starts restarting pods.
- Explain the full causal chain with numbers.
- Which metrics would have told you before the pager did?
- Give the immediate mitigation and the permanent fix. Why is "raise the pool to 200" the wrong answer?
- What does `spring.jpa.open-in-view` have to do with this class of problem?

**J2. Self-invocation.** A refactor produced this:

```java
@Service
public class TripService {
    public TripView completeTrip(CompleteTrip cmd) {
        Fare fare = fareClient.finalFare(cmd.tripId());
        return persistCompletion(cmd, fare);
    }

    @Transactional
    public TripView persistCompletion(CompleteTrip cmd, Fare fare) {
        Trip trip = tripRepo.findById(cmd.tripId()).orElseThrow();
        trip.complete(fare);
        tripRepo.save(trip);
        outboxRepo.save(OutboxRecord.completed(trip));
        return TripView.of(trip);
    }
}
```

A week later, finance reports a handful of completed trips that were never charged.
- Why? Be precise about what Spring does and does not do here.
- List three ways to fix it and pick one.
- How would you catch this class of bug in CI rather than in production?

**J3. `REQUIRES_NEW` pool deadlock.** Someone adds an audit write with `@Transactional(propagation = REQUIRES_NEW)` called from inside the transition transaction, so that audit rows survive rollbacks. Under load the service freezes for exactly 30 seconds at a time, with no slow queries in the database. Explain, and give the pool-sizing formula that describes it.

**J4. Concurrent cancel and accept.** A rider taps Cancel at the same instant dispatch assigns a driver.
- With `@Version` optimistic locking on PostgreSQL at `READ COMMITTED`, describe exactly what each transaction sees and what SQL decides the winner.
- The loser retries. What should happen in each of the two possible orderings?
- Where must the retry live relative to the `@Transactional` boundary, and why?
- Why optimistic here rather than `SELECT ... FOR UPDATE`?

**J5. Pattern selection.** The transition logic today is a 900-line `switch` on status with nested `if`s per command. Product wants scheduled rides, multi-stop trips, and a city-specific cancellation fee.
- Redesign using the State pattern. Show the interface and one concrete state.
- Where does Strategy fit, and how is it different from State in this code?
- How should a late or duplicate command (for example `StartTrip` arriving after `COMPLETED`) be answered, and why does the HTTP status you choose matter for mobile clients?

**J6. Virtual threads.** A teammate proposes `spring.threads.virtual.enabled=true` on Java 21 "to fix the thread exhaustion from J1 for free."
- What does it fix and what does it not?
- What new failure does it introduce in this specific service?
- What is pinning, which JDK versions are affected, and how do you detect it?

**J7. GC pause.** The fare-settlement consumer runs G1 with a 6 GB heap. Some `TripCompleted` events embed the full route polyline (1–3 MB). Twice a day you see a 14-second stop-the-world pause in the GC log, followed immediately by a consumer group rebalance.
- Why do these particular events hurt G1?
- Why does a GC pause cause a rebalance even though heartbeats come from a background thread?
- Give three fixes at three different layers (event design, JVM, Kafka client).
- What else produces identical symptoms in a container and how do you rule it out?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Dual-write.** The original implementation:

```java
@Transactional
public void transition(...) {
    tripRepo.save(trip);
    kafkaTemplate.send("trip.events", tripId, event);
}
```

- Enumerate every failure interleaving and say whether it yields a lost event, a phantom event, or a duplicate.
- Why does swapping the order not help? Why do Kafka transactions not help? What about "listen to yourself" (publish only, and update the database from your own topic)?

**K2. Outbox design.** Design the transactional outbox.
- Schema, and which indexes it needs (careful).
- Polling relay versus change data capture: trade-offs, and which you choose at 15,000 events/s.
- With a polling relay that tracks "last published id", events are occasionally skipped forever. Explain the race.
- How do you stop the outbox table from growing without bound without causing vacuum pain?
- [Staff] The CDC connector is down for 6 hours. What breaks on the database, and what guard do you set?

**K3. Out-of-order events.** Events are keyed by `trip_id`, so "ordering is guaranteed." Yet the notification consumer processed `TripCompleted` before `TripStarted` for some trips. List at least five distinct ways this can happen in a real deployment.

**K4. Order-tolerant consumers.** Design the consumer so that out-of-order and duplicate delivery are harmless.
- What goes in the event to make this possible?
- What does the consumer store, and what is the exact SQL guard?
- When a gap is detected (version 7 arrives, last applied is 5), what are the options and which do you choose for fare settlement versus for a search-index projection?

**K5. Exactly-once charging.** Fare settlement calls the payment service on `TripCompleted`. Kafka redelivers after a rebalance. Show how the trip is charged exactly once even though delivery is at-least-once. Where does the deduplication record live, and why must it share a transaction with something?

**K6. Rebalance storm.** Fare-settlement group: 60 consumers, 128 partitions, default (eager) assignor, `max.poll.records=500`, `max.poll.interval.ms=300000`. The payment service slows from 80 ms to 800 ms per call. Lag climbs to millions, throughput drops to near zero, and the logs fill with `CommitFailedException` and "Attempt to heartbeat failed since group is rebalancing."
- Explain the feedback loop with arithmetic.
- Give the fixes in order of how quickly you can ship them.
- How do cooperative rebalancing, static membership, and the newer consumer group protocol each change the picture?
- Why is a rolling deploy of this group painful, and how do you make it boring?

**K7. Recovering from lag.** The storm is over. Lag is 5 million events and the consumer is I/O-bound on the payment call. You cannot add partitions today.
- How do you raise throughput without breaking per-trip ordering?
- How does offset commit work when records within a partition complete out of order?
- [Staff] What is the user-visible impact of 5 million delayed settlements, and what would you have built in advance to make this a non-event?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Names the outbox but cannot enumerate dual-write interleavings; says "Kafka guarantees ordering"; fixes pool exhaustion by raising the pool size |
| Senior | Correct causal chains with numbers; outbox plus idempotent consumer with a version guard; correct proxy explanation; ships safe consumer configuration |
| Staff | All of the above plus: cross-shard driver uniqueness, replication-slot and region-failure consequences, defends trade-offs (CDC versus polling, optimistic versus pessimistic), designs so the incident does not recur rather than tuning timeouts |
