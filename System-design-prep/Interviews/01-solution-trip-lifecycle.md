# 01 — Solution: Trip Lifecycle and State Machine (Uber)

Staff-level reference guide for `01-problem-trip-lifecycle.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The trip is a versioned aggregate in a sharded relational store. Every command runs in one short local transaction that (1) records the command id for idempotency, (2) runs the State-pattern transition, (3) updates the trip under optimistic locking, and (4) inserts an outbox row. Change data capture ships outbox rows to Kafka keyed by `trip_id`. Consumers assume at-least-once, possibly out-of-order delivery and protect themselves with a dedup table plus a per-trip version guard. No remote call ever happens while a database connection is held, and no slow work ever happens on a Kafka poll thread.

---

## 1. High-level design

```
 Rider app   Driver app   Dispatch
     \           |           /
      v          v          v
   +---------------------------+
   |  API Gateway (authn, rate |
   |  limit, region routing)   |
   +-------------+-------------+
                 |  REST / gRPC
                 v
   +---------------------------+   sync, with timeouts   +------------------+
   |  Trip Service (stateless) |------------------------>| Maps / Fare /    |
   |  Spring Boot, Java 21     |   (outside any DB tx)   | Driver-State svc |
   |  State machine + Outbox   |                         +------------------+
   +------+-------------+------+
          |             |
   read-through    one local tx: trip_command + trip + outbox
          v             v
   +-----------+   +-------------------------------+
   |  Redis    |   | PostgreSQL, 8 clusters        |
   | trip view |   | 64 logical shards by trip_id  |
   | cache     |   | primary + 2 sync/async reps   |
   +-----------+   +---------------+---------------+
                                   | WAL (logical replication slot per cluster)
                                   v
                   +-------------------------------+
                   | Debezium on Kafka Connect     |
                   | Outbox EventRouter transform  |
                   +---------------+---------------+
                                   v
                   +-------------------------------+
                   | Kafka topic trip.events       |
                   | key=trip_id, 128 partitions,  |
                   | RF=3, min.insync.replicas=2   |
                   +--+--------+---------+------+--+
                      |        |         |      |
                      v        v         v      v
                 Fare        Notifi-   Driver  Rider-history
                 settlement  cations   state   read model (CQRS)
                 (idempotent, version-guarded consumers)
```

### Write flow (a command)

1. Client sends `POST /v1/trips/{id}/commands` with a client-generated `commandId`.
2. Trip Service does any remote enrichment (ETA, final fare, driver reservation) **first**, with tight timeouts, holding no database connection.
3. One transaction on the trip's shard, typically 3–5 ms:
   - `INSERT INTO trip_command ... ON CONFLICT DO NOTHING`. Zero rows means a retry: return the current trip, do nothing.
   - Load the trip; the current `TripState` object decides the transition or rejects it.
   - `UPDATE trip SET ..., version = version + 1 WHERE trip_id = ? AND version = ?`.
   - `INSERT INTO outbox (...)` with the new version and a full snapshot of the trip.
4. Commit. Respond to the client. Evict or overwrite the Redis view.
5. Debezium reads the outbox insert from the WAL and produces to `trip.events` (typically 50–300 ms after commit).
6. On an optimistic lock failure, the whole of step 3 is retried in a new transaction (up to 3 attempts).

### Read flow

1. `GET /v1/trips/{id}`: Redis lookup (key `trip:{id}`, value includes `version`, TTL 60 s for active trips).
2. On a miss, read the shard primary (active trips are a small, hot working set), then populate Redis only if the cached version is lower.
3. Rider history and "driver's current trip" are served by separate read models built from `trip.events`, not by the trip shards (see A1).

---

## 2. Low-level design

### API contracts

```
POST /v1/trips
Headers: Idempotency-Key: <uuid>
Body:    { "riderId": 991, "cityId": 12, "productId": "uberx",
           "pickup": {"lat": 12.97, "lng": 77.59}, "dropoff": {...}, "fareQuoteId": "q_81" }
201:     { "tripId": 7234491001234, "status": "REQUESTED", "version": 0 }

POST /v1/trips/{tripId}/commands
Body:    { "commandId": "<uuid>", "type": "START_TRIP",
           "actor": {"type": "DRIVER", "id": 5512},
           "occurredAt": "2026-11-30T18:04:11Z", "payload": { } }
200:     { "tripId": ..., "status": "IN_PROGRESS", "version": 4, "applied": true }
200:     { ..., "applied": false }            # duplicate or late command; safe no-op
409:     { "code": "ILLEGAL_TRANSITION", "currentStatus": "CANCELLED", "version": 3 }
404 / 422 / 503 (with Retry-After)

GET /v1/trips/{tripId}
200:     { "tripId": ..., "status": ..., "version": ..., "driverId": ..., ... }
```

Event envelope on `trip.events` (key = `trip_id`):

```json
{ "eventId": "uuid", "type": "TripCompleted", "tripId": 7234491001234,
  "version": 6, "occurredAt": "...",
  "trip": { "status": "COMPLETED", "riderId": 991, "driverId": 5512, "cityId": 12,
            "fare": {"amountMinor": 34800, "currency": "INR"}, "routeRef": "s3://.../route.bin" } }
```

The event carries the **version** and a **state snapshot**. Both matter for K4. Large blobs (route polyline) are referenced, not embedded (J7).

### Schemas (PostgreSQL, per logical shard)

```sql
CREATE TABLE trip (
    trip_id        BIGINT       PRIMARY KEY,          -- time(41) | shard(10) | seq(12)
    rider_id       BIGINT       NOT NULL,
    driver_id      BIGINT,
    city_id        INT          NOT NULL,
    product_id     VARCHAR(24)  NOT NULL,
    status         VARCHAR(24)  NOT NULL,
    version        INT          NOT NULL DEFAULT 0,   -- optimistic lock and event sequence
    pickup_lat     DOUBLE PRECISION NOT NULL,
    pickup_lng     DOUBLE PRECISION NOT NULL,
    dropoff_lat    DOUBLE PRECISION,
    dropoff_lng    DOUBLE PRECISION,
    fare_minor     BIGINT,
    currency       CHAR(3),
    requested_at   TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL
);

-- Sweeper for stuck trips (e.g. REQUESTED for > 10 min). Partial: only the small active set is indexed.
CREATE INDEX ix_trip_active_stale ON trip (status, updated_at)
    WHERE status NOT IN ('COMPLETED', 'CANCELLED');

-- Command idempotency. Purged in batches after 7 days.
CREATE TABLE trip_command (
    trip_id            BIGINT      NOT NULL,
    command_id         UUID        NOT NULL,
    type               VARCHAR(24) NOT NULL,
    received_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (trip_id, command_id)
);

-- Transactional outbox. No secondary indexes: CDC reads the WAL, nothing queries this table.
CREATE TABLE outbox (
    id                 UUID         NOT NULL,
    aggregate_type     VARCHAR(32)  NOT NULL,           -- 'trip'
    aggregate_id       VARCHAR(32)  NOT NULL,           -- trip_id -> Kafka key
    aggregate_version  INT          NOT NULL,
    type               VARCHAR(48)  NOT NULL,           -- 'TripCompleted'
    payload            JSONB        NOT NULL,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);                      -- daily partitions, dropped after 3 days
```

Consumer side (fare settlement's own database):

```sql
CREATE TABLE processed_event (
    consumer     VARCHAR(48) NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE trip_settlement (
    trip_id       BIGINT PRIMARY KEY,
    last_version  INT         NOT NULL,
    status        VARCHAR(24) NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE settlement_job (
    trip_id          BIGINT PRIMARY KEY,                -- one settlement per trip, enforced
    idempotency_key  VARCHAR(64) NOT NULL,              -- 'trip-<id>-settle', sent to payments
    amount_minor     BIGINT      NOT NULL,
    currency         CHAR(3)     NOT NULL,
    state            VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempts         INT         NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_settlement_job_due ON settlement_job (next_attempt_at) WHERE state = 'PENDING';
```

### Key classes: State and Strategy

```java
public enum TripStatus {
    REQUESTED, DRIVER_ASSIGNED, DRIVER_ARRIVED, IN_PROGRESS, COMPLETED, CANCELLED;
    public boolean isTerminal() { return this == COMPLETED || this == CANCELLED; }
}

public sealed interface TripCommand
        permits AssignDriver, DriverArrived, StartTrip, CompleteTrip, CancelTrip {
    UUID commandId();
    long tripId();
}
public record AssignDriver(UUID commandId, long tripId, long driverId, int etaSeconds) implements TripCommand {}
public record CancelTrip(UUID commandId, long tripId, Actor actor, Instant occurredAt) implements TripCommand {}
// ... DriverArrived, StartTrip, CompleteTrip(fare)

/** Result of asking a state to handle a command. */
public record Transition(TripStatus next, List<TripEvent> events, boolean noop) {
    public static Transition to(TripStatus next, TripEvent... events) {
        return new Transition(next, List.of(events), false);
    }
    public static Transition noop() { return new Transition(null, List.of(), true); }
}

/** State pattern: one class per lifecycle state; each knows which commands it accepts. */
public interface TripState {
    TripStatus status();
    Transition on(Trip trip, TripCommand cmd);
}

@Component
final class DriverAssignedState implements TripState {
    private final CancellationFeePolicies feePolicies;           // Strategy lookup

    DriverAssignedState(CancellationFeePolicies feePolicies) { this.feePolicies = feePolicies; }

    @Override public TripStatus status() { return TripStatus.DRIVER_ASSIGNED; }

    @Override
    public Transition on(Trip trip, TripCommand cmd) {
        return switch (cmd) {
            case DriverArrived c -> Transition.to(TripStatus.DRIVER_ARRIVED, TripEvent.driverArrived(trip));
            case CancelTrip c -> {
                Money fee = feePolicies.forTrip(trip).feeFor(trip, c);
                yield Transition.to(TripStatus.CANCELLED, TripEvent.cancelled(trip, c.actor(), fee));
            }
            case AssignDriver c when c.driverId() == trip.getDriverId() -> Transition.noop();  // dispatch retry
            default -> throw new IllegalTransitionException(status(), cmd);
        };
    }
}

@Component
final class CompletedState implements TripState {
    @Override public TripStatus status() { return TripStatus.COMPLETED; }
    /** Terminal: every late command is acknowledged as a no-op so mobile clients stop retrying. */
    @Override public Transition on(Trip trip, TripCommand cmd) { return Transition.noop(); }
}

@Component
public class TripStates {
    private final Map<TripStatus, TripState> byStatus;
    public TripStates(List<TripState> states) {
        this.byStatus = states.stream().collect(Collectors.toMap(TripState::status, Function.identity()));
        if (byStatus.size() != TripStatus.values().length)
            throw new IllegalStateException("Every TripStatus needs a TripState bean");   // fail at startup
    }
    public TripState of(TripStatus status) { return byStatus.get(status); }
}

/** Strategy: how much to charge, selected by city and product. Orthogonal to which state we are in. */
public interface CancellationFeePolicy {
    Money feeFor(Trip trip, CancelTrip cmd);
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Trip store | PostgreSQL, 64 logical shards by `trip_id` on 8 clusters | Multi-row ACID transaction (trip + command + outbox) is the whole correctness story; mature CDC | **Cassandra / DynamoDB**: lightweight transactions exist, but an atomic write across trip and outbox items is awkward or costly, and conditional writes are slower than a row-level compare-and-set. **Single Postgres**: 15,000 writes/s plus 110 TB does not fit one primary. **Spanner / CockroachDB**: legitimately viable, removes manual sharding; rejected here on per-write latency and operational familiarity, and worth revisiting (say so in the interview) |
| Concurrency control | Optimistic (`version` column) | Two actors per trip, conflicts are rare, transactions are milliseconds | **`SELECT FOR UPDATE`**: fine too, but holds row locks across application round trips and turns latency blips into lock queues. **Redis distributed lock**: adds a second system whose failure modes (expiry during a pause) are worse than the database's own row versioning |
| Event publication | Transactional outbox + Debezium CDC | Atomic "state change and event" without a distributed transaction | **Dual write**: loses or invents events (K1). **Kafka transactions**: do not span the database. **Polling relay**: simpler, acceptable to perhaps 1–2,000 events/s, but adds query load, latency, and the skipped-id race (K2) |
| Event bus | Kafka, key = `trip_id` | Per-trip ordering, replay, many independent consumer groups | **SQS/SNS**: FIFO throughput limits per message group and no replay. **RabbitMQ**: no durable log to replay or to bootstrap a new read model. **Pulsar**: viable; key-shared subscriptions are attractive; ecosystem and in-house expertise favour Kafka |
| Read cache | Redis, versioned values | 60,000 reads/s of tiny hot objects | **Read replicas only**: replication lag gives riders stale state right after their own action, and the load is still on Postgres. **Local in-JVM cache**: no cross-pod invalidation |
| Runtime | Java 21, Spring Boot 3.3+, generational ZGC for services with large heaps | Low pause times; virtual threads available where useful | **G1 with default settings** for consumers handling large messages (J7) |
| Resilience | Resilience4j timeouts + circuit breaker on maps/fare/driver-state clients | Bounded latency on every remote dependency | Unbounded `RestTemplate` defaults (no timeout) |

---

## 4. Production code and configuration

### 4.1 Command handling: no self-invocation, retry outside the transaction, no remote calls inside

```java
@Service
public class TripCommandService {                       // NOT transactional
    private final TripEnricher enricher;                 // remote calls with timeouts + circuit breakers
    private final TripTransitionExecutor executor;       // separate bean => call goes through the proxy
    private final RetryTemplate optimisticRetry = RetryTemplate.builder()
            .maxAttempts(3)
            .retryOn(OptimisticLockingFailureException.class)
            .exponentialBackoff(10, 2.0, 80, true)       // 10 ms, 20 ms, jittered
            .build();

    public TripView handle(TripCommand cmd) {
        TripCommand enriched = enricher.enrich(cmd);     // ETA, final fare, driver reservation: no DB connection held
        return optimisticRetry.execute(ctx -> executor.apply(enriched));   // each attempt = fresh transaction
    }
}

@Component
class TripTransitionExecutor {
    private final TripRepository trips;
    private final TripCommandRepository commands;
    private final OutboxRepository outbox;
    private final TripStates states;

    @Transactional(timeout = 2)                          // seconds; a stuck statement cannot pin a connection
    public TripView apply(TripCommand cmd) {
        // 1. Idempotency: a concurrent duplicate blocks on the PK until we commit, then inserts 0 rows.
        if (commands.insertIfAbsent(cmd.tripId(), cmd.commandId(), cmd.getClass().getSimpleName()) == 0) {
            return TripView.of(trips.findById(cmd.tripId()).orElseThrow(TripNotFoundException::new), false);
        }

        // 2. State pattern decides.
        Trip trip = trips.findById(cmd.tripId()).orElseThrow(TripNotFoundException::new);
        Transition t = states.of(trip.getStatus()).on(trip, cmd);     // may throw IllegalTransitionException
        if (t.noop()) return TripView.of(trip, false);

        // 3. Optimistic write. Flush now so a version conflict surfaces here, not at commit.
        trip.apply(t);                                                // sets status, fields, updatedAt
        trips.saveAndFlush(trip);                                     // UPDATE ... WHERE trip_id=? AND version=?

        // 4. Outbox rows in the same transaction; version read after the flush.
        for (TripEvent e : t.events()) {
            outbox.save(OutboxRecord.of("trip", trip.getTripId(), trip.getVersion(), e));
        }
        return TripView.of(trip, true);
    }
}

public interface TripCommandRepository extends JpaRepository<TripCommandRow, TripCommandId> {
    @Modifying
    @Query(value = """
        INSERT INTO trip_command (trip_id, command_id, type)
        VALUES (:tripId, :commandId, :type)
        ON CONFLICT (trip_id, command_id) DO NOTHING
        """, nativeQuery = true)
    int insertIfAbsent(long tripId, UUID commandId, String type);
}
```

Why this shape:
- If the state rejects the command or the version check fails, the exception rolls back the `trip_command` insert too, so a retry is not mistaken for a duplicate.
- The retry wraps the transactional call from a different bean. Retrying inside the transaction would re-read the same stale persistence context in a transaction already marked rollback-only.

### 4.2 Datasource configuration

```yaml
spring:
  jpa:
    open-in-view: false                       # never hold a connection for the whole HTTP request
    properties:
      hibernate.connection.provider_disables_autocommit: true   # lets Hibernate delay acquiring the connection
                                                                # until the first statement, not at tx begin
  datasource:
    hikari:
      maximum-pool-size: 6                    # per physical cluster; see J1 for the arithmetic
      minimum-idle: 6                         # fixed-size pool: no resize latency under burst
      auto-commit: false                      # required for the delayed-acquisition setting above
      connection-timeout: 1000                # fail fast (ms); default 30000 turns a blip into an outage
      validation-timeout: 500
      max-lifetime: 1740000                   # 29 min, below any proxy/firewall idle cut-off
      keepalive-time: 120000
      leak-detection-threshold: 2000          # log a stack trace when a connection is held > 2 s
      data-source-properties:
        socketTimeout: 5                      # seconds; pgjdbc network read timeout
        options: "-c statement_timeout=1500 -c lock_timeout=500 -c idle_in_transaction_session_timeout=5000"
```

### 4.3 Debezium outbox connector

```json
{
  "name": "trip-outbox-cluster-03",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "trip-pg-03-primary",
    "database.dbname": "trips",
    "slot.name": "trip_outbox_03",
    "publication.autocreate.mode": "filtered",
    "table.include.list": "public.outbox",
    "tombstones.on.delete": "false",
    "heartbeat.interval.ms": "10000",

    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.route.by.field": "aggregate_type",
    "transforms.outbox.route.topic.replacement": "${routedByValue}.events",
    "transforms.outbox.table.field.event.id": "id",
    "transforms.outbox.table.field.event.key": "aggregate_id",
    "transforms.outbox.table.field.event.payload": "payload",
    "transforms.outbox.table.fields.additional.placement": "type:header:eventType,aggregate_version:header:version",

    "producer.override.acks": "all",
    "producer.override.enable.idempotence": "true",
    "producer.override.linger.ms": "5",
    "producer.override.batch.size": "65536",
    "producer.override.compression.type": "lz4"
  }
}
```

PostgreSQL guard rails: `max_slot_wal_keep_size = 200GB` (a dead connector cannot fill the disk), plus an alert on `pg_replication_slots` retained WAL above 20 GB.

### 4.4 Idempotent, order-tolerant consumer that never blocks the poll loop

```java
@Component
class TripSettlementListener {
    private final TripEventCodec codec;
    private final SettlementProjector projector;

    @KafkaListener(topics = "trip.events", groupId = "fare-settlement", concurrency = "4")
    public void onEvent(ConsumerRecord<String, byte[]> record) {
        projector.project(codec.decode(record));          // a few ms of local DB work; no remote calls
    }
}

@Component
class SettlementProjector {
    private static final String CONSUMER = "fare-settlement";
    private final ProcessedEventRepository processed;
    private final TripSettlementRepository settlements;
    private final SettlementJobRepository jobs;

    @Transactional
    public void project(TripEventEnvelope e) {
        // 1. Duplicate delivery (rebalance, redrive, CDC restart): PK conflict => 0 rows => skip.
        if (processed.insertIfAbsent(CONSUMER, e.eventId()) == 0) return;

        // 2. Out-of-order delivery: only move forward. 0 rows => a newer version was already applied.
        if (settlements.advance(e.tripId(), e.version(), e.trip().status()) == 0) return;

        // 3. The side effect is recorded, not performed. PK on trip_id caps it at one job per trip.
        if (e.type() == TripEventType.TRIP_COMPLETED) {
            jobs.insertIfAbsent(e.tripId(), "trip-" + e.tripId() + "-settle",
                                e.trip().fare().amountMinor(), e.trip().fare().currency());
        }
    }
}

public interface TripSettlementRepository extends JpaRepository<TripSettlementRow, Long> {
    @Modifying
    @Query(value = """
        INSERT INTO trip_settlement (trip_id, last_version, status)
        VALUES (:tripId, :version, :status)
        ON CONFLICT (trip_id) DO UPDATE
           SET last_version = EXCLUDED.last_version, status = EXCLUDED.status, updated_at = now()
         WHERE trip_settlement.last_version < EXCLUDED.last_version
        """, nativeQuery = true)
    int advance(long tripId, int version, String status);
}
```

A separate worker pool drains `settlement_job` with `SELECT ... WHERE state='PENDING' AND next_attempt_at <= now() ORDER BY next_attempt_at LIMIT 50 FOR UPDATE SKIP LOCKED`, claims the rows, commits, then calls the payment service with the stored `idempotency_key`. Slow payments now mean a growing job table, not a rebalance.

### 4.5 Kafka consumer configuration

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 100                    # 100 x ~5 ms of DB work = 0.5 s per poll
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        group.instance.id: ${POD_NAME}         # static membership; needs stable names (StatefulSet)
        session.timeout.ms: 45000
        heartbeat.interval.ms: 15000
        max.poll.interval.ms: 60000            # far above the worst-case batch, far below "forever"
        fetch.max.bytes: 5242880
        max.partition.fetch.bytes: 1048576
    listener:
      ack-mode: batch
```

JVM for the consumer: `-XX:+UseZGC -XX:+ZGenerational -XX:MaxRAMPercentage=70 -Xlog:gc*,safepoint:file=/var/log/gc.log:time,uptime:filecount=5,filesize=50m`.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Sharding key

| Key | Good | Bad |
|---|---|---|
| `trip_id` (hash, shard bits embedded in the id) | Uniform spread; every command is a single-shard point operation; routing needs no lookup | Rider history and driver lookups are not co-located |
| `rider_id` | Rider history is one shard | Driver and dispatch commands arrive with a trip id, so you need a `trip -> rider` lookup; heavy riders skew little, but it buys nothing for the write path |
| `city_id` | Driver and trip co-located; local queries easy | Wildly skewed: a handful of megacities dominate; hot shards exactly when it matters (A2) |

**Choose `trip_id`.** The write path is the correctness-critical, latency-critical path and it is always addressed by trip id. Serve other access patterns with **CQRS read models** fed by `trip.events`:
- Rider history: a store partitioned by `rider_id`, clustered by time (Cassandra or a per-rider-shard table). Eventually consistent by a second or so; nobody notices on a history screen.
- Driver's current trip: owned by the driver-state service, keyed by `driver_id` (also needed for A3).

The embedded shard bits use **logical** shards (64 or 1,024), mapped to physical clusters by configuration, so you can move a logical shard without rewriting ids.

#### A2. Hot shards

- `trip_id` hash: the hot city's trips spread evenly; global load rises 12%, no shard is special. Nothing to do.
- `rider_id`: also uniform.
- `city_id`: the shard holding that city takes a multiple of its normal load. Write latency climbs, lock and connection queues form, and other cities on the same physical cluster suffer too.

If you picked `city_id` and are mid-incident, re-sharding is not an option tonight. You shed: raise polling intervals on status reads via a client config flag, serve reads from cache only, disable non-essential writes (audit, analytics side tables), and add vertical headroom if the platform permits it. Afterwards: split the hot city into sub-shards by `hash(trip_id)` within the city, or migrate to `trip_id` with dual writes and a backfill.

#### A3. One active trip per driver

A partial unique index such as `UNIQUE (driver_id) WHERE status IN (active states)` works **only within one shard**. With `trip_id` sharding the two trips are on different shards, and each insert sees no conflict.

Fix: the invariant belongs to whoever owns driver state, keyed by `driver_id`. Assignment becomes a two-step saga:

1. **Reserve the driver**: `UPDATE driver_state SET state='RESERVED', trip_id=:t, lease_until=now()+30s, epoch=epoch+1 WHERE driver_id=:d AND state='AVAILABLE'`. One row updated means success; zero means the driver is taken. This is a single-row compare-and-set on the driver's own shard, so exactly one of the two concurrent requests wins.
2. **Assign on the trip** (`AssignDriver` carrying the reservation epoch). On success, the driver-state consumer of `trip.events` confirms `RESERVED -> ON_TRIP`.
3. **Compensation**: if step 2 fails or never happens, the lease expires and a sweeper releases the driver. If a late `AssignDriver` arrives with a stale epoch, the trip service rejects it (fencing).

The local partial unique index is still worth keeping per shard as defence in depth, but say clearly that it is not the guarantee.

#### A4. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Trip Service pods | None individually (stateless) | N+2 across zones; liveness on a separate management port and thread pool |
| A Postgres primary | 1/8 of trips cannot transition until failover (10–30 s) | Synchronous replica in a second zone, automated failover (Patroni or managed equivalent); clients retry with the same `commandId` |
| Shard map / config | Wrong routing is catastrophic | Versioned, checksummed, cached locally; changes are staged |
| Redis | Reads fall through to Postgres; risk of a read stampede | Cluster mode with replicas; request coalescing; rate-limit fallback reads |
| **Debezium connector** (one task per database — a Postgres slot has one reader) | Commands keep succeeding, events stop: no notifications, no settlement. Silent unless you alert on it | Connect cluster restarts the task on another worker and resumes from the stored LSN (at-least-once, so duplicates). Alert on outbox-to-Kafka lag, measured as now minus `created_at` of the latest published event |
| **Replication slot** | While the connector is down the slot retains WAL; disk fills; the **primary** stops accepting writes. A publishing problem becomes a trip outage | `max_slot_wal_keep_size`, alert on retained WAL, runbook to drop and re-snapshot |
| Primary failover and the slot | Before PostgreSQL 17, logical slots do not follow a failover; the connector must recreate the slot and events committed in between can be missed | PostgreSQL 17 failover slots, or Patroni permanent-slot handling; plus a reconciliation job comparing `trip.version` with the last published version |
| Kafka cluster | Connector backs up (events are safe in the outbox/WAL); consumers stall | RF=3, `min.insync.replicas=2`, rack awareness; the outbox is the buffer |

The Staff-level observation: the outbox moves the coupling, it does not remove it. Kafka being down no longer fails commands, but a stuck CDC pipeline can still take down the database through WAL retention unless you cap it.

#### A5. Consistency versus availability

- **Trip state transitions: consistent.** Two drivers on one trip or a charge for a cancelled trip are unacceptable. Under a partition, a shard without a reachable primary refuses commands; clients retry idempotently.
- **Status reads: available, bounded staleness.** A rider may see `DRIVER_ASSIGNED` for a second after the driver tapped "arrived". Acceptable. What is not acceptable is a rider's **own** action appearing to un-happen (they cancel, the next poll shows the trip active). Fix with versioned cache writes (never overwrite a higher version), write-through on the command path, and returning the new state in the command response so the client can ignore older versions.
- **Downstream consumers: eventual**, with the event version making convergence deterministic.
- **Driver location: available**, lossy, last-write-wins. Not this service's problem, but say it to show you know which data deserves which guarantee.

#### A6. Latency versus throughput on the publish path

| Setting | Effect | Cost |
|---|---|---|
| `acks=all`, `min.insync.replicas=2`, RF=3 | No acknowledged event lost on a single broker failure | Latency waits on the slowest in-sync replica; with only 2 replicas left in sync, losing one more blocks produce |
| `enable.idempotence=true` | Retries cannot duplicate or reorder within a partition | Negligible |
| `linger.ms=5`, `batch.size=64KB` | Fewer, larger requests; much higher throughput | Up to 5 ms extra per event; irrelevant against a 1 s budget |
| `compression.type=lz4` | 3–4x less network and disk for JSON | Some CPU |
| 128 partitions | Consumer parallelism and headroom | More partitions means more open files, longer controller failover, and smaller per-partition batches. Do not jump to 1,000 "to be safe" |
| CDC polling of the WAL | 50–300 ms typical lag | Under a write burst, a single-threaded connector per database is the ceiling: about 15,000 events/s over 8 clusters is roughly 2,000/s each, comfortable |

Per-partition throughput at 15 MB/s total is about 120 KB/s. Partitions are sized for consumer concurrency, not broker throughput.

#### A7. [Staff] Region failure

- **What can be lost:** with asynchronous cross-region replication, the last few hundred milliseconds to seconds of committed transitions (non-zero RPO). Also outbox rows committed but not yet shipped.
- **Options:** synchronous cross-region commit removes the loss and adds 30–80 ms to every write, plus it couples availability to the inter-region link. Most marketplaces accept a small RPO and repair.
- **Continuing in-flight trips:** the standby region is promoted for the affected cities. The trip rows may be slightly behind reality. The **driver app is a second source of truth**: it knows the trip id and the last state it performed. On reconnect it presents its state; the server accepts a forward jump (for example from `DRIVER_ASSIGNED` to `IN_PROGRESS`) through a dedicated `Resync` command validated against the state machine. Uber has publicly described using driver phones to carry trip state across a data-centre failover; the principle is that the edge device holds enough to rebuild.
- **Idempotency across the failover:** `trip_command` rows may also be missing, so a retried command could apply twice. The state machine makes that harmless: the second `StartTrip` meets `IN_PROGRESS` and is a no-op.
- **When the old region returns:** it must not accept writes (fence by a region epoch in the shard map). Its unreplicated tail is diffed against the new primary: transitions that the new region also has are dropped; anything conflicting goes to a reconciliation queue. Events already published from the old region with versions the new region reissued are neutralised by the consumers' version guard, though the content could differ, so publish a corrective snapshot event with a higher version for every trip touched in the loss window.
- **Money:** settlement is delayed during reconciliation rather than risked. A late charge is recoverable; a wrong one costs a refund and trust.

### Java, Spring Boot, and concurrency

#### J1. Connection pool exhaustion

**Causal chain.** `@Transactional` on the method means the proxy opens a transaction, which by default acquires a JDBC connection **before the method body runs** and holds it until the method returns. The HTTP call to maps therefore runs while a connection is checked out.

- Healthy: hold time is about 55 ms. Connections needed = 400 req/s x 0.055 s = 22. The pool of 20 was already marginal.
- Degraded: hold time is about 3 s. Needed = 400 x 3 = 1,200. Available: 20. Capacity through this endpoint drops to 20 / 3 = about 7 req/s.
- The other 393 req/s block in `HikariPool.getConnection()` for up to `connectionTimeout` (default 30 s). All 200 Tomcat threads are parked within half a second.
- Now **every** endpoint is dead, including ones that never touch maps, because they share the Tomcat threads and the pool. Liveness probes on the same port time out; Kubernetes restarts pods; surviving pods take more traffic; the failure cascades. The database itself is nearly idle, which is the tell.

**Metrics that warn early:** `hikaricp_connections_pending` above zero for a sustained period; `hikaricp_connections_usage_seconds` p99 jumping from tens of milliseconds to seconds; `hikaricp_connections_acquire_seconds` rising; `tomcat_threads_busy` approaching max; p99 of the maps client. Alert on pending connections and on usage time, not on "active = max", which is too late.

**Immediate mitigation:** open the circuit on the maps call (fall back to a cached or dispatch-supplied ETA), or drop the client timeout to 300 ms. Either restores hold times.

**Permanent fix:**
1. Remote calls happen **before** the transaction (section 4.1). The transaction contains only local SQL.
2. Timeout, circuit breaker, and a bulkhead on every remote client.
3. `connection-timeout: 1000` so the service sheds load quickly instead of queueing for 30 s.
4. `leak-detection-threshold` to log who holds connections for seconds.
5. Liveness probe on the management port with its own thread pool, so slowness is not mistaken for death.

**Why not raise the pool to 200:** 80 pods x 200 = 16,000 connections against databases that perform best with tens of active backends; each Postgres connection is a process with memory and scheduler cost. You would move the queue into the database, where it also slows healthy queries. And 200 is still six times short of 1,200. The pool is a deliberate bulkhead; size it for database capacity (roughly cores x 2 plus a little, shared across all pods via a pooler such as PgBouncer), and fix the hold time.

**Open-in-view:** with `spring.jpa.open-in-view=true` (Spring Boot's default), the persistence context stays open for the whole web request. Once anything in the request touches the database, the connection can stay checked out until the response is rendered, including time spent in remote calls and serialization made after the service method returned. It recreates this exact bug without any visible `@Transactional`. Set it to `false`. The related setting `hibernate.connection.provider_disables_autocommit=true` (with Hikari `auto-commit: false`) lets Hibernate postpone acquiring the connection until the first statement instead of at transaction begin, which shrinks hold time further.

#### J2. Self-invocation

**Why charges went missing.** Spring implements `@Transactional` with a proxy that wraps the bean. Only calls that enter **through the proxy** are intercepted. `completeTrip` is not transactional, and it calls `persistCompletion` on `this` — the raw object — so the annotation is never consulted. There is no surrounding transaction. Each repository call runs in its own short transaction (Spring Data's repository methods are transactional by themselves): `tripRepo.save` commits, then `outboxRepo.save` commits separately. If the pod is killed, the connection times out, or the outbox insert throws between the two, the trip is `COMPLETED` with no outbox row. No event means no settlement. This is the dual-write problem recreated inside one database.

A second, quieter symptom: with no transaction, there is no shared persistence context, so dirty checking and the optimistic lock behave differently from what the author assumed.

**Fixes:**
1. **Move the transactional method to another bean** and inject it (section 4.1). Chosen: explicit, testable, and it also gives the retry a clean boundary.
2. Use `TransactionTemplate` inside the method: programmatic, immune to proxy rules, good for narrow scopes.
3. Self-inject the proxy (`@Lazy @Autowired TripService self`) or switch to AspectJ weaving. Both work; both surprise the next reader.

Putting `@Transactional` on `completeTrip` "fixes" atomicity but puts the fare HTTP call inside the transaction, which is J1 again.

**Catching it in CI:**
- An ArchUnit rule: no method may call a `@Transactional` method of its own class.
- On the write path, mark the outbox repository `@Transactional(propagation = MANDATORY)`. It then throws `IllegalTransactionStateException` whenever it is called without an existing transaction, turning silent data loss into a failing test.
- An integration test that injects a failure after the trip save and asserts the trip is unchanged.

#### J3. `REQUIRES_NEW` pool deadlock

`REQUIRES_NEW` suspends the outer transaction and opens a second one, which needs a **second connection while the first is still held**. With a pool of 20 and 20 or more concurrent requests, all 20 threads can hold their outer connection at the same moment and all ask for an inner one. None is available, and none will be released, because every holder is waiting. They sit for `connectionTimeout` (30 s), fail together, release everything, and the cycle repeats. The database shows idle-in-transaction sessions and no slow queries.

HikariCP's sizing rule for avoiding this: `pool size >= Tn x (Cm - 1) + 1`, where `Tn` is the maximum number of threads that can be in this code path and `Cm` is the maximum connections one thread holds simultaneously. With 200 threads and `Cm = 2`, that is 201 — not a real option.

Fixes, in preference order: write the audit record to the outbox or to a log pipeline in the same transaction if it only needs to survive commit; if it must survive rollback, write it **after** the outer transaction ends (catch, then audit) or hand it to a bounded async executor with its own small dedicated pool; or limit concurrency of that code path with a semaphore smaller than the pool.

Related propagation trap worth mentioning: an inner `REQUIRED` method that throws marks the shared transaction rollback-only; catching the exception in the outer method then yields `UnexpectedRollbackException` at commit. (Covered in depth in scenario 02.)

#### J4. Concurrent cancel and accept

Both transactions read the trip at `version = 1`, `status = REQUESTED`.

- T1 (assign): `UPDATE trip SET status='DRIVER_ASSIGNED', driver_id=..., version=2 WHERE trip_id=? AND version=1`.
- T2 (cancel): `UPDATE trip SET status='CANCELLED', version=2 WHERE trip_id=? AND version=1`.

Whichever statement reaches the row first takes the row lock. The other **blocks**. When the first commits, PostgreSQL at `READ COMMITTED` re-evaluates the blocked statement's `WHERE` clause against the newly committed row version: `version` is now 2, the predicate fails, zero rows are updated. Hibernate sees an update count of zero and throws `OptimisticLockException` (Spring: `ObjectOptimisticLockingFailureException`). The loser's transaction rolls back, including its `trip_command` insert and outbox row. The decision is made by the database's row lock plus the version predicate, not by anything in the JVM.

**Retry outcomes** (new transaction, fresh read, state machine re-run):
- Assign won, cancel retries: the trip is `DRIVER_ASSIGNED`; cancelling is legal there, possibly with a fee determined by the fee policy. The trip becomes `CANCELLED`, and the event tells driver-state to release the driver.
- Cancel won, assign retries: the trip is `CANCELLED`; `AssignDriver` is illegal. Return 409 to dispatch, which releases the driver reservation from A3.

Both orders end in a consistent state without special-case code, which is the argument for making the state machine the only place that decides.

**Retry placement:** outside the transactional boundary. After the failure the transaction is rollback-only and the persistence context holds the stale entity; retrying inside would re-read the stale copy from the first-level cache and fail forever. If you use annotations, `@Retryable` must wrap `@Transactional` (retry advice outermost); with both on one method that depends on advice ordering, which is why section 4.1 uses two beans and an explicit `RetryTemplate`.

**Why optimistic:** contention per trip is two or three actors and conflicts are rare (well under 1% of transitions), so the cost is an occasional cheap retry. `SELECT ... FOR UPDATE` would also be correct, and is preferable on genuinely hot rows (inventory counters, scenario 03) where optimistic retries would thrash. On trips it adds a lock held across at least two round trips per transaction for no benefit.

#### J5. Pattern selection

**State** (code in section 2): one class per lifecycle state, each implementing `on(trip, command)`. Benefits over the switch:
- Legal transitions for a state are in one screen of code, and adding a state (`SCHEDULED`, `AT_STOP`) is a new class plus the commands that lead into it, not edits scattered through a 900-line method.
- The sealed `TripCommand` hierarchy with pattern matching makes each state's handled set explicit; the `default` branch is the single place illegal transitions are rejected.
- The registry fails at startup if a status has no state class.
- States are stateless singletons; the data lives on the `Trip`. Easy to unit test as a table: (state, command) -> expected transition.

For scheduled rides: add `ScheduledState` accepting `Activate` (to `REQUESTED`) and `CancelTrip`. For multi-stop: `IN_PROGRESS` handles `ArriveAtStop` / `DepartStop` as self-transitions that bump the version and emit events, or split into sub-states if behaviour differs.

**Strategy versus State.** State answers "given where the trip is, what may happen next?" and the object in play **changes as the trip progresses**. Strategy answers "which algorithm computes this value?" and is **selected by configuration** (city, product), not by lifecycle. The cancellation fee is a Strategy: `FlatFeePolicy`, `TimeAndDistancePolicy`, `NoFeeWithinGracePolicy`, looked up by `(cityId, productId)`. The state decides *whether* a cancel is allowed and delegates *how much* to the strategy. Encoding city rules inside state classes would multiply classes (states x cities).

**Late and duplicate commands.** A `StartTrip` arriving after `COMPLETED` is almost always a mobile retry from a tunnel. Answer **200 with `applied: false` and the current state**. A 4xx/5xx makes naive clients retry or show an error for something the user already did; a 409 is reserved for commands that are genuinely wrong and need a client decision (assigning a driver to a cancelled trip). Rule of thumb: if the command's intent is already satisfied or overtaken, it is a no-op; if it contradicts the current state, it is a conflict.

#### J6. Virtual threads

**What it fixes:** the Tomcat thread ceiling. Requests blocked on I/O no longer consume an OS thread each, so 200 slow requests do not starve health checks and unrelated endpoints.

**What it does not fix:** the scarce resource in J1 is the connection pool, not threads. With virtual threads, instead of 200 requests queueing for 20 connections, you can have 20,000. The pool is hit by an unbounded herd: mass `connectionTimeout` failures, large memory in queued request state, and no natural backpressure to the load balancer. The service's concurrency limit used to be implicit (the Tomcat pool); now you must make it explicit: a semaphore-based bulkhead in front of database work sized to the pool, fail-fast connection timeout, and load shedding at the edge. The J1 fix (no remote call inside the transaction) is still the fix.

**Pinning.** A virtual thread is pinned to its carrier (platform) thread when it blocks while inside a `synchronized` block or method, or in a native frame. The carrier cannot run other virtual threads meanwhile; with a carrier pool the size of the CPU count, a few pinned threads stall the whole application, and it can deadlock outright if the lock holder needs a carrier to make progress. This affects JDK 21 through 23. JDK 24 (JEP 491) removed pinning for `synchronized`; native frames still pin. On 21: use a recent pgjdbc (42.6+ replaced `synchronized` with `ReentrantLock`), check other libraries, and detect with `-Djdk.tracePinnedThreads=full` or the JFR event `jdk.VirtualThreadPinned`.

Other cautions: `ThreadLocal`-cached heavy objects multiply by the number of virtual threads; never pool virtual threads; CPU-bound work gains nothing. Verdict: adopt it for the I/O-heavy enrichment path together with an explicit bulkhead, and do not present it as the fix for pool exhaustion.

#### J7. GC pause

**Why these events hurt G1.** G1 divides the heap into regions; with a 6 GB heap the region size is 2 MB. Any object of half a region or more (1 MB here) is **humongous**: allocated directly in the old generation in contiguous regions, never moved by young collections. A 3 MB polyline arrives as a `byte[]`, is decoded into a `String`, then into object graphs — several multi-megabyte allocations per event. They fragment the old generation; eventually an evacuation fails ("to-space exhausted") or no contiguous run is free, and G1 falls back to a **full, stop-the-world collection** that takes seconds on a multi-gigabyte heap.

**Why that causes a rebalance.** The heartbeat thread is a Java thread; a stop-the-world pause stops it too. No heartbeat reaches the group coordinator for 14 s. If `session.timeout.ms` is 10 s (the default before Kafka 3.0), the coordinator declares the member dead and rebalances. When the consumer wakes, its commit is rejected (its generation is stale), and the batch is reprocessed by whoever owns the partitions now.

**Fixes at three layers:**
1. **Event design (the real fix):** claim-check. Store the polyline in object storage and put a reference in the event. Events stay around 1 KB. Enforce with `max.request.size` / `message.max.bytes` and a schema review.
2. **JVM:** generational ZGC (`-XX:+UseZGC -XX:+ZGenerational` on 21; generational is the default mode from 23), which handles large objects without multi-second pauses, at some throughput and memory overhead. Or stay on G1 with `-XX:G1HeapRegionSize=8m` so 3 MB objects are no longer humongous, and watch `Humongous Allocation` causes in the GC log.
3. **Kafka client:** `session.timeout.ms=45000` (the modern default) so an occasional few-second pause does not evict the member; cooperative assignor so an eviction does not stop the whole group; smaller `max.partition.fetch.bytes` so fewer large records are in memory at once.

**Look-alikes to rule out:** CPU throttling by the container's CFS quota (check `container_cpu_cfs_throttled_periods_total`; the GC log shows short GC time but long wall-clock gaps); the node swapping; a long time-to-safepoint (`-Xlog:safepoint` shows "reaching safepoint" time); the heap sized above the container limit, leading to OOM kills rather than pauses (`MaxRAMPercentage` around 70).

### Database, transactions, and Kafka

#### K1. Dual-write

`kafkaTemplate.send` is asynchronous and is not part of the database transaction. Interleavings for "save then send, inside `@Transactional`":

| What happens | Result |
|---|---|
| Send succeeds, then the transaction fails to commit (constraint, optimistic lock at flush, deadlock victim, connection drop) | **Phantom event**: consumers act on a transition that never happened. A rider is charged for a trip still in progress |
| Commit succeeds, the send's async result is a failure (broker unavailable, buffer full, record too large) and nobody checks the future | **Lost event** |
| Commit succeeds, process dies before the producer's buffered batch is flushed | **Lost event** |
| Blocking on `send().get()` inside the transaction, send times out but the broker actually wrote it, transaction rolls back | **Phantom event**, and you have now put a network call inside the transaction (J1) |
| Send succeeds, commit succeeds, the client times out and retries the command with no idempotency | **Duplicate event** |

**Swap the order** (commit, then send): no phantoms, but a crash between the two loses the event. **Send in an after-commit hook**: same loss window. There is no ordering of two independent writes that is atomic.

**Kafka transactions** make a set of Kafka writes (and consumer offsets) atomic with each other. They do not enlist the database. Spring's chained or synchronized transaction managers commit the two resources one after the other — "best effort one-phase commit" — and still leave a window. True two-phase commit across Postgres and Kafka is not available (Kafka is not an XA resource in practice) and would couple command availability to Kafka's.

**Listen to yourself** (publish the intent to Kafka only; the service's own consumer applies it to the database): atomic in the sense that there is one write, and legitimate in event-sourced designs. Rejected here because the command must be validated against current state and the caller needs a synchronous answer (was my cancel accepted, what is the fee). You would lose read-your-writes and have to handle rejection asynchronously.

**Outbox**: turn the second write into a row in the same database transaction; something else delivers it at-least-once. Atomicity comes from the local transaction; duplicates are handled by consumers.

#### K2. Outbox design

**Schema:** section 2. Fields that matter: a unique event `id` (consumer dedup), `aggregate_id` (Kafka key), `aggregate_version` (ordering), `type`, `payload`, `created_at`.

**Indexes:** with CDC, none beyond the primary key. Nothing queries the table; every index is pure write amplification on the hottest insert path. With a polling relay you need exactly one, supporting the poll (for example a partial index on unpublished rows).

**Polling versus CDC:**

| | Polling relay | CDC (Debezium) |
|---|---|---|
| Moving parts | A scheduled job in your service | Kafka Connect cluster, replication slots, connector operations |
| Latency | Poll interval (100 ms–1 s) | 50–300 ms |
| Database load | Constant queries plus updates/deletes to mark rows published (bloat) | Reads the WAL; no queries |
| Ordering | Fragile with several relay instances | WAL order equals commit order |
| Ceiling | Low thousands of events/s | Tens of thousands per database |
| Risk | Skipped rows (below) | Slot WAL retention; slot loss on failover |

At 15,000 events/s: **CDC**. For a small service doing 50 events/s, polling with `FOR UPDATE SKIP LOCKED` is the right, boring choice — say so, because choosing Debezium for everything is a Staff-level smell.

**The skipped-id race.** Ids from a sequence (or timestamps) are assigned at insert time, but rows become visible at **commit** time. Transaction A takes id 100 and stalls; transaction B takes id 101 and commits. The relay reads up to 101, publishes it, and records "last published = 101". A commits. Row 100 is below the high-water mark and is never read. Fixes: do not use a high-water mark — select unpublished rows by a `published` flag (or delete on publish) with `FOR UPDATE SKIP LOCKED`; or only read rows older than the oldest in-flight transaction (compare against `pg_snapshot_xmin(pg_current_snapshot())`); or use CDC, which sees commits in commit order by construction.

Per-trip ordering through the outbox holds because two transitions of one trip cannot commit in the wrong order: the second one's `UPDATE` blocks on the first one's row lock.

**Bounded growth.** Row-by-row deletes of 300 million rows a day create dead tuples faster than autovacuum comfortably clears, bloating the table and delaying vacuum elsewhere. Use **daily range partitions and drop partitions** older than a few days: a metadata operation, no vacuum debt. Alternatives: delete the row in the same transaction that inserts it (Debezium still sees the insert in the WAL; the table stays empty — efficient, but you lose the debugging trail), or skip the table entirely with `pg_logical_emit_message`, which writes the event straight into the WAL.

**[Staff] Connector down for 6 hours.** The replication slot pins WAL from its last confirmed position. Six hours at peak write rates is hundreds of gigabytes. When the volume fills, the primary stops accepting writes: the outbox, meant to decouple you from Kafka, has taken down trip commands. Guards: `max_slot_wal_keep_size` (the slot is invalidated instead of the disk filling — you then re-snapshot the retained outbox partitions, which is another reason to keep three days of them), alert on retained WAL and on connector task state, and enable Debezium heartbeats so the slot advances on low-traffic databases. Consumers must tolerate the duplicates a re-snapshot produces, which they already do.

#### K3. How events for one key arrive out of order

1. **Producer retries without idempotence.** With `max.in.flight.requests.per.connection > 1` and `enable.idempotence=false`, batch 1 fails and is retried after batch 2 succeeded. (Idempotent producers preserve order up to 5 in-flight requests.)
2. **Partition count increased.** `hash(key) % N` changes; new events for a live trip go to a different partition than its earlier events, and two partitions have no mutual order.
3. **Non-blocking retries.** The consumer failed on `TripStarted` (dependency timeout), sent it to a retry topic, moved on, and processed `TripCompleted` first. The same for dead-letter redrives hours later.
4. **Concurrency inside the consumer.** A worker pool that does not key by trip; or batch handling with parallel streams.
5. **Polling outbox relay with several instances**, or the skipped-id race from K2, publishing rows in a different order than they committed.
6. **Events for the same trip produced to different topics or by different producers** (driver-app events on one topic, trip events on another): no ordering across topics, ever.
7. **Multi-region.** Topic mirroring preserves per-partition order within one source, but after a failover, events from the old and new regions interleave.
8. **Rebalance redelivery.** A consumer that lost its partition still has a buffered batch in flight; the new owner starts from the last committed offset. The slow old consumer applies an older event after the new owner applied a newer one. This one is easy to miss: it is duplication that looks like reordering.
9. **Wrong key.** Someone keyed by `driver_id` or left the key null for a new event type.

The conclusion to state: partition ordering is a property of one producer session writing to one partition and one consumer reading it serially. Real systems violate at least one of those regularly, so consumers must not depend on it for correctness.

#### K4. Order-tolerant consumers

**In the event:** a unique `eventId`; the aggregate's monotonically increasing `version` (the optimistic lock column, so it is gap-free per trip by construction); and a **state snapshot**, not only a delta (event-carried state transfer).

**In the consumer:** `processed_event(consumer, event_id)` for duplicates, and `last_version` per trip for ordering. The guard is the conditional upsert in section 4.4: apply only if `incoming.version > stored.last_version`. Both writes share one local transaction with the consumer's own state change.

**On a gap** (version 7 arrives, last applied is 5):

| Option | When |
|---|---|
| **Apply anyway, latest snapshot wins.** Version 6 arriving later is dropped as stale | State projections: search index, rider-history read model, caches, driver state. Because the event carries full state, skipping an intermediate version loses nothing |
| **React to the specific event regardless of gaps** | Consumers that care about one transition. Fare settlement only needs `TripCompleted`, which carries the fare. It does not matter whether it saw `TripStarted`. The job table's primary key guarantees one settlement |
| **Park and wait** (hold version 7 in a pending table until 6 arrives, with a timeout that fetches current state from the trip API) | Consumers that truly need every transition in order, such as an audit ledger or per-transition billing. Costly; avoid by design where you can |
| **Block the partition and retry** | Almost never: one missing event stalls every trip on that partition |

The design principle: prefer events and handlers that make order irrelevant (snapshots, idempotent upserts, commutative operations) over machinery that restores order.

#### K5. Exactly-once charging

Delivery is at-least-once, so "exactly once" means **effectively once through idempotency**, in two layers:

1. **Consumer-side dedup in the same transaction as its effect.** `processed_event` insert, version guard, and the `settlement_job` insert commit atomically (section 4.4). If the consumer crashes before commit, nothing was recorded and redelivery repeats the work. If it crashes after commit but before the offset commit, redelivery hits the primary key and is skipped. The dedup record must share a transaction with the effect: recorded separately, a crash between the two either loses the effect (marker first) or repeats it (effect first). Offsets are not a dedup mechanism — they are committed separately and rewind on rebalance.
2. **Idempotency key on the external call.** The worker calls payments with `Idempotency-Key: trip-<id>-settle`, a deterministic key derived from the business fact, not a random UUID per attempt. If the worker crashes after the payment succeeded but before marking the job done, the retry sends the same key and the payment service returns the original result. A timeout is an **unknown** outcome, not a failure: retry with the same key, never with a new one.

`settlement_job.trip_id` as primary key adds a structural cap: there cannot be two jobs for one trip even if two different events (a replayed completion with a new event id after a region failover) both ask for one.

Kafka's exactly-once semantics (transactions plus `read_committed`) apply to consume-transform-produce within Kafka. They do nothing for a database write or an HTTP call.

#### K6. Rebalance storm

**The loop, with numbers.**
- Healthy: 500 records x 80 ms = 40 s per `poll()` batch. Under the 300 s `max.poll.interval.ms`. Fine, though already one batch behind real time.
- Degraded: 500 x 800 ms = **400 s** per batch. The consumer does not call `poll()` within 300 s, so the client proactively leaves the group.
- The coordinator rebalances. With the eager assignor, **every** consumer revokes **all** partitions and stops while the group re-forms.
- The evicted consumer finishes its batch at 400 s and tries to commit: `CommitFailedException`. None of those 500 records are committed. The partition's new owner starts again from the old offset: 500 payments re-requested (K5 is why that is not 500 double charges).
- The new owner also takes 400 s, is also evicted. Every eviction triggers another stop-the-world rebalance. The evicted consumer rejoins — another rebalance. With 60 members repeatedly leaving and joining, the group spends its life rebalancing: "Attempt to heartbeat failed since group is rebalancing".
- Net progress is close to zero because no batch ever commits. Lag grows at the full ingest rate, and the duplicate payment calls add load to the already slow payment service.

**Fixes, fastest first:**
1. **Config push (minutes):** `max.poll.records` down to 20–50, so the worst case (50 x 2 s client timeout) stays far below `max.poll.interval.ms`. Throughput per consumer is unchanged; batches now commit.
2. **Bound the slow call:** client timeout around 2 s and a circuit breaker. When open, **pause** the listener container rather than failing records fast, or you will burn through the topic into the dead-letter topic.
3. **Cooperative rebalancing** (`CooperativeStickyAssignor`): only partitions that actually move are revoked; the rest keep processing. Migrating from eager needs two rolling bounces (first with both assignors listed, then with eager removed).
4. **Structural fix (section 4.4):** take the slow call off the poll thread. The listener does milliseconds of local database work per record and records a job; a separate worker pool with its own concurrency limit and retry schedule calls payments. Poll duration no longer depends on anyone else's latency. Alternatively, hand records to a keyed worker pool and `pause()` the partitions while the pool is busy, continuing to call `poll()` so the consumer stays alive (K7).

**How the protocol features change things:**
- **Cooperative (incremental) rebalancing:** rebalances still happen but stop being stop-the-world. A storm becomes a drizzle.
- **Static membership** (`group.instance.id`): a member that restarts and rejoins within `session.timeout.ms` gets its old assignment back with **no rebalance**. It does not help with `max.poll.interval.ms` violations in the way people hope: the stuck member is still removed and its partitions reassigned.
- **New consumer group protocol** (KIP-848, generally available in Kafka 4.0; `group.protocol=consumer`): assignment is computed by the broker and reconciled incrementally per member through heartbeats. There is no global synchronization barrier, so one slow or flapping member does not stall the others. Requires brokers and clients that support it.

**Rolling deploys.** With eager assignment and dynamic membership, each of 60 pods causes two rebalances (leave, join): 120 full stops in one deploy, each costing seconds of group-wide pause plus redelivery of uncommitted work. Make it boring: static membership with stable identities (a StatefulSet, so `group.instance.id` survives restarts; with a Deployment the pod name changes each rollout and the benefit is lost), `session.timeout.ms` longer than a pod restart (45 s against a 20 s restart), cooperative assignor, graceful shutdown that finishes and commits the in-flight batch, and `maxUnavailable` sized so capacity stays adequate.

**Alerts that catch it early:** rebalance rate per group; time between polls (`kafka_consumer_time_between_poll_max` approaching `max.poll.interval.ms`); commit failure count; lag in **seconds**, not messages.

#### K7. Recovering from lag

**Raising throughput without adding partitions.** Consumer count is capped at the partition count (128), and each consumer is serial and I/O-bound. Parallelise **within** a partition while keeping per-key order:

- The poll thread dispatches each record to one of N single-threaded lanes chosen by `hash(tripId) % N`. Records for the same trip always share a lane and stay ordered; different trips proceed in parallel. With 16 lanes and 800 ms calls, one consumer goes from about 1.25 to about 20 records/s.
- Backpressure: when lanes are full, `pause()` the assigned partitions and keep calling `poll()` (which returns nothing but keeps the member alive); `resume()` when there is room.
- On partition revocation, stop dispatching, wait briefly for in-flight work, commit what is contiguous.

With the section 4.4 design the same result comes for free: the listener drains the topic at database speed into `settlement_job`, and the worker pool's concurrency is a tuning knob independent of Kafka (rows are per-trip, so there is nothing to order).

**Offsets with out-of-order completion.** An offset commit means "everything below this is done". If offsets 10, 11, 13 are complete and 12 is in flight, you may commit only 12 (the next offset to read). Track completions per partition and commit the **highest contiguous** completed offset plus one. After a crash, 13 is redelivered though it finished — acceptable because handlers are idempotent. Bound the number of uncommitted completed records so that one stuck record cannot cause unbounded redelivery; after a retry budget it goes to a dead-letter topic so the watermark can advance. (This is what libraries such as Confluent's parallel consumer implement.)

**During catch-up:** check that the payment service can absorb the catch-up rate, or you recreate the incident — rate-limit the workers to its stated capacity. Prioritise if needed: fresh events first on a separate consumer group or lane so new trips settle on time while the backlog drains.

**[Staff] User impact and what to build in advance.**
- Impact: riders are charged minutes to hours late, receipts are late, driver earnings and instant payouts are delayed (drivers notice first), and card pre-authorisations may expire before capture on long delays, turning some charges into collection failures. Nothing is lost and nothing is double-charged.
- Built in advance: an SLO on **settlement delay** (event time to charge time) with paging at, say, 5 minutes; lag measured in time; the poll loop decoupled from the dependency so a slow payment service produces a backlog of jobs, not a consumer-group failure; a circuit breaker that pauses consumption; a documented catch-up runbook with rate limits agreed with the payments team; capacity headroom (normal utilisation under 50%, so a backlog drains at 2x real time); and a game-day that injects 10x latency into the payment client in staging to prove all of the above.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| "Connection is not available" with an idle database | Remote call or long work while holding a connection (`@Transactional`, open-in-view, `REQUIRES_NEW`) | Shrink the transaction to local SQL; fail-fast timeouts; do not grow the pool |
| Completed trips with no event | Self-invocation bypassed the proxy; two autocommits | Transactional method on a separate bean; `MANDATORY` on the outbox repository |
| Phantom or lost events | Dual write | Transactional outbox + CDC |
| Skipped outbox rows | High-water mark on ids that commit out of order | Flag/delete-based polling or CDC |
| Disk full on the primary | Stalled replication slot | `max_slot_wal_keep_size`, slot-lag alert |
| Completed-before-started at a consumer | Retry topics, repartitioning, redelivery, multi-producer | Version + snapshot in the event; conditional upsert |
| Double charge risk | At-least-once delivery | Dedup row in the same transaction; deterministic idempotency key |
| Lag rising, zero throughput, `CommitFailedException` | Batch time exceeds `max.poll.interval.ms`; eager rebalances | Smaller batches, slow work off the poll thread, cooperative assignor, static membership |
| Rebalance right after a long GC pause | Humongous allocations on G1; short session timeout | Claim-check large payloads; ZGC or larger regions; 45 s session timeout |
