# 22 — Solution: Member Activity Event Pipeline (LinkedIn)

Staff-level reference guide for `22-problem-activity-event-pipeline.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Events are Avro, one topic per event type, with every schema registered in a schema registry under a **transitive** compatibility mode, because a platform that promises replay must be able to read its oldest retained record with its newest code. Structural change is absorbed by Avro resolution; semantic change (renames, unit changes) is absorbed by an Adapter layer selected from the writer schema. Derived stores are idempotent projections keyed by natural event identity and stamped with event time, so replays and duplicates are harmless. Replays go into a new table with a new consumer group and are verified before reads are switched. Compacted topics are treated as "latest value per key, per partition, eventually" — never as a deduplicated table — and partition counts are fixed at creation because changing them silently breaks ordering, joins, and compaction.

---

## 1. High-level design

```
  500 services (tracking library: Avro serialize, schema id cache, non-blocking send)
        |                                      ^
        |  produce (key = viewer member id)    | schema id lookup (cached), CI registration
        v                                      |
  +---------------------------+        +---------------------+
  | Kafka local cluster, DC-A |        |  Schema Registry    |
  |  ProfileViewEvent (64 p)  |        |  (stores schemas in |
  |  FeedImpression  (256 p)  |        |  compacted _schemas)|
  |  ... ~3,000 topics        |        +---------------------+
  |  member-privacy-settings  |
  |   (compacted, 64 p)       |
  +------+-------------+------+
         |             |  mirror (MirrorMaker 2)
         |             v
         |     +---------------------------+       +------------------------+
         |     | Kafka aggregate cluster   |------>| Lake sink (Connect)    |
         |     | (all DCs merged)          |       | Iceberg / Parquet, 5 y |
         |     +---------------------------+       +-----------+------------+
         v                                                     |
  +-------------------------------+                            | backfill (Spark)
  | WVYP projector (Spring Kafka) |                            v
  |  Adapter: writer schema ->    |        +-----------------------------------+
  |           ProfileView         |------->| Cassandra                         |
  |  privacy state (from compacted|        |  profile_views_by_viewee_v<N>     |
  |  topic, same partitioning)    |        |  idempotent rows, event-time TTL  |
  |  bounded async writes,        |        +----------------+------------------+
  |  commit after success         |                         ^
  +---------------+---------------+                         | read (table alias)
                  |                                +--------+---------+
                  v                                |  WVYP read API   |
        audit counts per tier/time bucket          +------------------+
```

### Write flow

1. A service calls `tracker.emit(event)`. The library serializes with a cached schema id (5-byte header + Avro binary), appends to the producer buffer, and returns. It never blocks the request thread; if the buffer is full the event is dropped and counted (analytics tier) or the call fails (billing tier).
2. The producer batches (`linger.ms`, compression) and writes to the local cluster. `ProfileViewEvent` is keyed by **viewer** member id.
3. The WVYP projector polls a batch, adapts each record to the domain type `ProfileView`, resolves private mode, and issues idempotent Cassandra inserts with the event's own timestamp and a TTL computed from event time.
4. Only after every write in the batch has succeeded does the listener return, letting the container commit offsets.
5. In parallel, MirrorMaker copies topics to the aggregate cluster, and a sink connector writes them to the lake. Every tier publishes per-topic, per-time-bucket counts to an audit topic.

### Read flow

1. `GET /v1/members/{id}/profile-views?cursor=` reads `(viewee_id, day)` partitions newest first, paging by clustering key.
2. Rows flagged `anonymous` are rendered without viewer identity. Daily counts come from an aggregates table that is overwritten, not incremented (K7).
3. The API reads through a table alias (`current = v7`) held in configuration, which is what makes blue/green rebuilds possible (K6, K8).

---

## 2. Low-level design

### API contract

```
GET /v1/members/{memberId}/profile-views?limit=20&cursor=<opaque day|viewedAt|viewerId>
200: { "views": [ { "viewer": {"memberId": 991, "anonymous": false},
                    "viewedAt": "2026-11-30T18:04:11Z", "source": "SEARCH" } ],
       "nextCursor": "...", "countLast90Days": 412 }
```

### Event schemas (Avro)

```json
{ "type": "record", "name": "ProfileViewEvent", "namespace": "com.example.tracking",
  "semanticVersion": 1,
  "fields": [
    { "name": "eventId",   "type": { "type": "string", "logicalType": "uuid" } },
    { "name": "viewerId",  "type": "long" },
    { "name": "vieweeId",  "type": "long" },
    { "name": "timestamp", "type": "long", "doc": "epoch SECONDS" }
  ] }
```

```json
{ "type": "record", "name": "ProfileViewEvent", "namespace": "com.example.tracking",
  "semanticVersion": 2,
  "fields": [
    { "name": "eventId",        "type": { "type": "string", "logicalType": "uuid" } },
    { "name": "viewerMemberId", "type": "long", "aliases": ["viewerId"] },
    { "name": "vieweeId",       "type": "long" },
    { "name": "viewedAtMs",     "type": { "type": "long", "logicalType": "timestamp-millis" } },
    { "name": "source", "type": { "type": "enum", "name": "ViewSource",
                                  "symbols": ["UNKNOWN", "SEARCH", "FEED", "DIRECT"], "default": "UNKNOWN" },
      "default": "UNKNOWN" },
    { "name": "privateMode", "type": ["null", "boolean"], "default": null,
      "doc": "viewer's setting at the time of the view; null = not stamped" }
  ] }
```

`semanticVersion` is a custom schema property. Avro ignores it; the Adapter layer reads it (J4).

### Derived store (Cassandra)

```sql
CREATE TABLE profile_views_by_viewee_v7 (
    viewee_id  bigint,
    day        date,
    viewed_at  timestamp,
    viewer_id  bigint,
    event_id   uuid,
    source     text,
    anonymous  boolean,
    PRIMARY KEY ((viewee_id, day), viewed_at, viewer_id)
) WITH CLUSTERING ORDER BY (viewed_at DESC, viewer_id ASC)
  AND default_time_to_live = 7776000;                 -- 90 days; overridden per write (K7)

-- Overwritten by a windowed job; never incremented.
CREATE TABLE profile_view_counts_v7 (
    viewee_id      bigint,
    day            date,
    views          int,
    unique_viewers int,
    PRIMARY KEY (viewee_id, day)
);
```

The primary key is the event's natural identity: the same event always lands on the same row.

### Key classes: Adapter

```java
/** The one type handlers know about. No Avro types leak past the adapter. */
public record ProfileView(UUID eventId, long viewerId, long vieweeId,
                          Instant viewedAt, String source, Boolean privateModeAtView) {}

/** Adapter: one per semantic version of the wire schema. */
public interface ProfileViewAdapter {
    int semanticVersion();
    ProfileView adapt(GenericRecord wire);
}

@Component
final class ProfileViewV1Adapter implements ProfileViewAdapter {
    @Override public int semanticVersion() { return 1; }
    @Override public ProfileView adapt(GenericRecord r) {
        return new ProfileView(
                UUID.fromString(r.get("eventId").toString()),
                (Long) r.get("viewerId"),
                (Long) r.get("vieweeId"),
                Instant.ofEpochSecond((Long) r.get("timestamp")),      // v1 is SECONDS
                "UNKNOWN",
                null);                                                  // not stamped: resolve from settings state
    }
}

@Component
final class ProfileViewV2Adapter implements ProfileViewAdapter {
    @Override public int semanticVersion() { return 2; }
    @Override public ProfileView adapt(GenericRecord r) {
        return new ProfileView(
                UUID.fromString(r.get("eventId").toString()),
                (Long) r.get("viewerMemberId"),
                (Long) r.get("vieweeId"),
                Instant.ofEpochMilli((Long) r.get("viewedAtMs")),      // v2 is MILLIS
                r.get("source").toString(),
                (Boolean) r.get("privateMode"));
    }
}

@Component
public class ProfileViewAdapters {
    private final Map<Integer, ProfileViewAdapter> byVersion;

    public ProfileViewAdapters(List<ProfileViewAdapter> adapters) {
        this.byVersion = adapters.stream()
                .collect(Collectors.toMap(ProfileViewAdapter::semanticVersion, Function.identity()));
    }

    public ProfileView adapt(GenericRecord wire) {
        Object v = wire.getSchema().getObjectProp("semanticVersion");   // writer schema, as fetched by id
        int version = v instanceof Number n ? n.intValue() : 1;         // pre-property schemas are v1
        ProfileViewAdapter adapter = byVersion.get(version);
        if (adapter == null) throw new UnknownSchemaVersionException(wire.getSchema().getFullName(), version);
        return adapter.adapt(wire);
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Serialization | Avro binary with the registry wire format | Compact (no field names on the wire), explicit reader/writer schema resolution, good tooling for compatibility checks | **JSON**: 3–5x larger, no enforced contract. **Protobuf**: equally valid; field numbers make renames free, but "required-ness" and defaults behave differently and the lake ecosystem here is Avro-first. Say that either works and that the registry discipline matters more than the format |
| Contract enforcement | Schema registry, `FULL_TRANSITIVE` default, registration in CI only | Breaking changes rejected before deploy; consumers fetch writer schemas by id | **Schemas in a shared jar**: every change is a coordinated release across 500 services. **No registry, schema in each message**: 400-byte events with a 2 KB schema attached |
| Topic layout | One topic per event type | Independent retention, partitions, ACLs; consumers subscribe to what they need | **One firehose**: every consumer pays to skip 99% of traffic. **Per team**: mixes types and couples consumers to org charts |
| Derived store | Cassandra, partition `(viewee_id, day)` | Write-heavy, time-ordered, TTL-native, upsert semantics make idempotent replay natural | **PostgreSQL**: 54 billion rows with a rolling 90-day delete is painful. **Redis**: memory cost at 5 TB. **Elasticsearch**: unnecessary for a single access pattern |
| Privacy resolution | Stamp at source; fall back to state built from the compacted settings topic | Deterministic on replay (A5) | **Join only**: result depends on when you replay. **Read-time lookup only**: extra hop on every read and retroactive semantics the product may not want |
| Replay strategy | New consumer group into a new table version; alias switch | Old store keeps serving; bad rows are not carried over; rollback is an alias flip | **Reset the live group**: in-place, cannot remove spurious rows, no rollback |
| Long history | Lake (Iceberg/Parquet) as the system of record beyond 7 days | Rebuilds without keeping petabytes on brokers | **Infinite Kafka retention**: 36 PB on broker disks. **Tiered storage**: a reasonable middle ground where the Kafka version and operator maturity allow it; replay speed from object storage is the thing to test |
| Cross-DC | Local clusters plus mirrored aggregate | Producers stay local and available; consumers needing a global view read the aggregate | **One stretched cluster**: latency and partition risk on every produce |

---

## 4. Production code and configuration

### 4.1 Projector: commit after success, bounded in-flight writes, event-time writes

```java
@Component
class ProfileViewListener {
    private static final Duration WINDOW = Duration.ofDays(90);

    private final ProfileViewAdapters adapters;
    private final PrivacyState privacy;                 // materialised from member-privacy-settings
    private final CqlSession cassandra;
    private final PreparedStatement insert;             // INSERT ... USING TIMESTAMP ? AND TTL ?
    private final Semaphore inFlight = new Semaphore(512);
    private final Clock clock;

    // constructor omitted

    @KafkaListener(topics = "ProfileViewEvent", groupId = "${wvyp.group-id}",
                   batch = "true", concurrency = "8")   // 8 pods x 8 = 64 = partition count
    public void onBatch(List<ConsumerRecord<Long, GenericRecord>> records) throws Exception {
        List<CompletableFuture<?>> writes = new ArrayList<>(records.size());

        for (ConsumerRecord<Long, GenericRecord> rec : records) {
            if (rec.value() == null) continue;                          // undecodable: handled by the error path (see 04)
            ProfileView v = adapters.adapt(rec.value());

            int ttl = (int) Duration.between(clock.instant(), v.viewedAt().plus(WINDOW)).toSeconds();
            if (ttl <= 0) continue;                                     // already outside the window (replays)

            boolean anonymous = v.privateModeAtView() != null
                    ? v.privateModeAtView()
                    : privacy.isPrivate(v.viewerId());                  // fallback for unstamped (v1) events

            BoundStatement stmt = insert.bind(
                    v.vieweeId(), LocalDate.ofInstant(v.viewedAt(), ZoneOffset.UTC), v.viewedAt(),
                    v.viewerId(), v.eventId(), v.source(), anonymous,
                    v.viewedAt().toEpochMilli() * 1000,                 // write timestamp = event time (micros)
                    ttl);

            inFlight.acquire();                                         // backpressure: at most 512 outstanding
            writes.add(cassandra.executeAsync(stmt).toCompletableFuture()
                    .whenComplete((rs, err) -> inFlight.release()));
        }

        // Do not return until every write is durable. Any failure throws, the batch is redelivered,
        // and redelivery is harmless because the writes are idempotent.
        CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new)).get(20, TimeUnit.SECONDS);
    }
}
```

### 4.2 Client configuration

```yaml
spring:
  kafka:
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.LongDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 500
      properties:
        spring.deserializer.value.delegate.class: io.confluent.kafka.serializers.KafkaAvroDeserializer
        schema.registry.url: https://schema-registry.internal:8081
        specific.avro.reader: false            # GenericRecord with the WRITER schema; the adapter decides
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 120000
    listener:
      type: batch
      ack-mode: batch

    producer:                                   # analytics tier defaults in the tracking library
      key-serializer: org.apache.kafka.common.serialization.LongSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      acks: "1"
      compression-type: zstd
      batch-size: 262144
      buffer-memory: 67108864
      properties:
        schema.registry.url: https://schema-registry.internal:8081
        auto.register.schemas: false           # the schema must already be registered by CI
        linger.ms: 50
        max.block.ms: 50                       # never hold a request thread; metadata is warmed at startup
        delivery.timeout.ms: 30000
```

Billing tier overrides: `acks: all`, `enable.idempotence: true`, topic `min.insync.replicas=2`, and a send failure is surfaced to the caller rather than dropped.

### 4.3 Topic and registry configuration

```
# Compacted settings topic
cleanup.policy=compact
min.cleanable.dirty.ratio=0.2
max.compaction.lag.ms=604800000        # a superseded value is cleaned within 7 days (erasure bound)
delete.retention.ms=1209600000         # tombstones kept 14 days: the longest a consumer may be offline
segment.ms=86400000                    # roll daily so the active segment does not shield old data
```

```
# Registry: global default, then a compatibility check in CI before any deploy
PUT  /config                                   {"compatibility": "FULL_TRANSITIVE"}
POST /compatibility/subjects/ProfileViewEvent-value/versions/latest   {"schema": "..."}
```

```
# In-place replay of an inactive group (K6). The group must have no active members.
kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group wvyp-projector \
  --topic ProfileViewEvent --reset-offsets --to-datetime 2026-11-27T00:00:00.000 --execute
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Topic and key design

**One topic per event type.** Each type gets its own retention, partition count, ACLs, and schema subject; consumers read only what they use. A firehose forces every consumer to deserialize and discard nearly everything (J1 shows what that costs). Per-team topics mix unrelated types and break when teams reorganise.

**Subject naming.** With one type per topic, the default `TopicNameStrategy` (`<topic>-value`) is right: the topic is the contract. `RecordNameStrategy` or `TopicRecordNameStrategy` are for topics that deliberately carry several record types whose relative order matters (for example all events of one aggregate); compatibility is then checked per record type, and consumers must handle a union.

**Key = viewer, not viewee.**
- Skew: a celebrity profile receives millions of views; keyed by viewee, one partition takes them all (hot-key mechanics in 03 and 07). No single viewer can produce that volume, so viewer keys are uniform.
- Join: private mode is a property of the **viewer**. Keying by viewer co-partitions the events with `member-privacy-settings` (same key, same partitioner, same partition count), so the projector instance that owns partition 17 of one also owns partition 17 of the other and can hold just that slice of settings locally.
- Ordering: WVYP does not need per-viewee order from Kafka. Each view is an independent, idempotent insert, and the store sorts by `viewed_at`. Choose the key for load and joins when the consumer does not need order — and say explicitly that this was a choice.

#### A2. Capacity

- **Ingress:** peak 1.5M/s x 400 B = 600 MB/s. At a conservative 40 MB/s of produce per broker (leaving room for replication traffic, which triples the write volume, and for consumers): 600 / 40 = **15 brokers** for throughput.
- **Disk:** 20 TB/day x RF 3 x 7 days = 420 TB. At 60% target utilisation: 700 TB provisioned. With 20 TB usable per broker: **35 brokers**. Disk is the binding constraint, which is why retention is 7 days and the lake holds history.
- **Feed impressions partitions:** 800,000/s peak. A well-written consumer handles perhaps 20,000 events/s per partition (J1), so 40 partitions is the floor. Use **256**: headroom for 5x growth and slower consumers, because the count will not be changed later (K5).
- **`ProfileViewEvent`:** 20,000/s peak x 400 B = 8 MB/s; two partitions would carry it. Use **64**, sized for consumer parallelism (Cassandra writes are the slow part) and to match the settings topic.
- **Compressed reality:** zstd on batched Avro typically halves these byte figures; size on uncompressed numbers and treat the rest as margin.

#### A3. Single points of failure

**Registry down for 40 minutes:**
- Producers that have already serialized each of their schemas once **keep working**: the schema-to-id mapping is cached in the serializer.
- Consumers keep working for every schema id they have already seen.
- **Fail:** a producer or consumer that restarts or scales out (cold cache); any consumer meeting a schema id for the first time; every deploy that registers or checks a schema. An autoscaling event during the outage produces pods that cannot serialize.
- Mitigations: several registry instances behind a load balancer (reads are served by any instance; writes go through a single primary, so registration pauses on primary loss but lookups do not); the library resolves its schema ids at startup and reports not-ready if it cannot, so a cold pod never takes traffic; consumers retry with backoff and **pause** rather than dead-letter on registry errors.

**Where schemas live:** in a Kafka topic (by default `_schemas`), single partition, **compacted**. If that topic's cleanup policy is changed to `delete`, or a blanket retention change is applied to "all topics", old schema records are removed. Every event already written still carries its 4-byte id, and nothing can decode it. Guards: protect the topic's configuration, back it up regularly, alert on its config drift, and keep schema files in source control so ids could in principle be re-mapped.

Other SPOFs: the mirror (if it stops, the aggregate cluster and lake fall behind silently — alert on mirror lag and audit counts); the lake sink; the Cassandra cluster for WVYP reads (multi-rack replication, `LOCAL_QUORUM`).

#### A4. Durability versus latency

| | Analytics tier (page views, impressions) | Billing tier (ad clicks, paid actions) |
|---|---|---|
| `acks` | `1` | `all` with `min.insync.replicas=2` |
| Idempotent producer | optional | required |
| On buffer full / broker trouble | drop and count | fail the call; caller decides (often an outbox, 01) |
| Batching | large (`linger.ms` 50, 256 KB) | modest |
| Acceptable loss | under 0.01% | zero |

`acks=1` loses acknowledged events when a leader dies before followers copy them. That is a fair trade for page views and unacceptable for money.

**Proving it:** an **audit pipeline**. The library counts events produced per topic per 10-minute event-time bucket and publishes the counts; each tier (local cluster consumer, aggregate cluster, lake) publishes the same counts for what it saw. A dashboard compares tiers. A bucket that reads 99.2% complete at the lake is a visible, attributable loss rather than a surprise months later. LinkedIn has publicly described auditing its Kafka pipelines this way. Drops in the library are counted too, so "we dropped 0.004% under buffer pressure" is a number, not a guess.

#### A5. The privacy join

| Approach | Setting changes after the view | Replay six weeks later |
|---|---|---|
| **(a) Stamp at source** (`privateMode` in the event) | The view reflects the setting at view time. Stable | Identical result every time: the fact is in the event |
| **(b) Stream-table join** against settings state | Depends on timing: whether the settings update was consumed before or after the view event. Two runs can differ | Joins old views against **today's** settings: a member who was public then and private now becomes anonymous retroactively, or the reverse — a privacy incident if someone who was private is now shown |
| **(c) Read-time lookup** | Always the current setting, retroactively | Unaffected by replay, but adds a dependency and latency to every read |

**Choose (a) as the primary, (b) as the fallback** for old events that were never stamped, and be explicit about the product rule. If the rule is "private mode hides you retroactively", use (c) or overlay it on (a). The general principle worth stating: **a projection that joins a stream against latest-state is not deterministic under replay.** Either put the needed facts in the event, or keep the table versioned by time and join as-of event time.

#### A6. Latency versus throughput

| | WVYP projector (freshness under 10 s) | Lake sink (throughput, large files) |
|---|---|---|
| Consumer fetch | `fetch.min.bytes=1`, short `fetch.max.wait.ms` | `fetch.min.bytes` around 1 MB, `fetch.max.wait.ms` 500 |
| Batch | 500 records, commit per batch | tens of thousands of records, commit per file |
| Gives up | Efficiency: many small fetches | Latency: minutes, by design, to avoid small files (12) |

Producer side is shared, so it is set for the common good: `linger.ms=50` adds at most 50 ms (irrelevant to a 10 s budget) and makes batches large enough for zstd to work well. Raising linger further helps the brokers but starts to eat the freshness budget of low-latency consumers on other topics; set it per tier, not globally.

#### A7. [Staff] Two data centres

**Offsets are not portable.** An offset is a position in one partition's log on one cluster. The mirrored copy on another cluster has its own offsets: the mirror started at a different time, retries produce duplicates, and compaction or retention differ. Offset 5,000,000 in DC-A corresponds to some other number in the aggregate or in DC-B.

**Options for failover:**
- Seek by **timestamp** on the target cluster (`offsetsForTimes`) to a point safely before the last processed event time, and reprocess the overlap.
- Use MirrorMaker 2's checkpoints and offset translation (it can also write translated offsets for idle groups on the target, in versions that support it). Translation is deliberately conservative: it lands at or before the true position.
- Either way the projector **re-reads some events**. That is fine only because writes are idempotent (K7).

**What survives mirroring:** per-partition order from a single source cluster. What does not: order between events of the same key produced in different data centres (they are merged into the aggregate with no global order), and exactly-once (mirroring is at-least-once unless specifically configured otherwise, and consumers should not rely on it).

**Consequences for the projector:** idempotent, order-insensitive writes; event-time stamps for conflict resolution; no reliance on offsets as identity (use `eventId`); and lag measured in event time so that "how far behind is the other side" has a meaningful answer at failover.

### Java, Spring Boot, and concurrency

#### J1. Deserialization cost

**Where the time goes:** decoding all sixty fields to use four; allocating a `GenericRecord`, boxed numbers, and `Utf8` objects per field; converting `Utf8` to `String` (a copy and a decode per string); `get("name")`, which is a name lookup per access; and `toString()`, which renders the whole record as JSON — evaluated even when debug logging is off if it is passed as an eagerly built argument.

**Fixes, by payoff:**
1. Delete the eager `toString()`. Use parameterised logging with a guard.
2. **Project with a reader schema** containing only the four fields. Avro still has to walk the binary (it is not a random-access format) but skipping a field is far cheaper than materialising it, and the allocation mostly disappears.
3. Use **`SpecificRecord`** (generated classes: positional access, no name lookups) or access `GenericRecord` by field position resolved once.
4. Keep strings as `Utf8`/`CharSequence` unless you need a `String`; compare bytes where possible.
5. Reuse decoders and, where the API allows, record instances.
6. If still hot: generated "fast" deserializers that compile a decoder per (writer, reader) schema pair — LinkedIn has open-sourced one in its Avro utilities — or move the consumer off the firehose to a pre-filtered topic.
7. Check decompression: it is per batch and often a visible slice; `lz4` decodes faster than `zstd` at a worse ratio.

| | CPU | Allocation | Coupling |
|---|---|---|---|
| `GenericRecord`, full schema | Highest | Highest | None: handles any schema |
| `SpecificRecord` | Lower | Medium | Compile-time classes; deploy-order rules apply (J5) |
| Projected reader schema | Lowest | Lowest | Must keep the projection compatible |

**GC link:** at 800,000 events/s, even 1 KB of garbage per event is 800 MB/s of allocation. Young collections become very frequent, and objects that survive a batch get promoted (06 covers the mechanics). Confirm with JFR allocation profiling or async-profiler in allocation mode: the top frames will be Avro's reader and `Utf8`. The decode fix is also the GC fix.

Note the tension with section 2: the WVYP projector deliberately uses `GenericRecord` with the writer schema so the adapter can see the version. At 20,000 events/s that costs a fraction of a core. Optimise where the flame graph says, not everywhere.

#### J2. Registry client behaviour

**The canary incident.** `auto.register.schemas` defaults to `true` in the Confluent serializer. The feature-branch build carried a locally modified schema; on first send, the serializer **registered it as a new version** of the production subject (it passed whatever compatibility mode the subject had, or the mode was lax). Events from that pod now carry a schema id that downstream consumers' assumptions do not cover (J5). A branch build changed a production contract with no review.

**Production settings:** `auto.register.schemas=false`. Schemas are registered only by the CI pipeline of the repository that owns them, after a compatibility check. With the flag off, the serializer looks up the id of the schema it was given and **fails** if that exact schema is not registered — which is the desired behaviour for a rogue build.

**The cold-start failure.** The cache is per process and in memory: schema → id on the producer, id → schema on the consumer. It survives a registry outage only for entries already loaded. A pod that started during or just before the outage had nothing cached; its first `send()` of each type needs the registry. Fix: at startup, resolve ids for every schema the service can emit and warm producer metadata; gate readiness on it. Then a registry outage cannot affect a pod that is serving.

A related trap in older client versions: constructing a new `Schema` object per message (parsing the schema text each time) defeats an identity-keyed cache and eventually throws a "too many schema objects" error. Parse once, hold the instance.

**Wire format:** one magic byte (`0`), a 4-byte big-endian schema id, then the Avro binary body. No schema, no field names. A payload produced without the registry serializer has no such header, and the deserializer fails with an unknown magic byte — a poison record (04).

#### J3. Consumer thread model and a silent data-loss bug

**Why views were lost.** `executeAsync` returns as soon as the request is queued. The listener returns, the container considers the record processed, and the offset is committed. During the brown-out the queued writes timed out or were rejected — after their offsets were already committed. Nothing redelivers them. Lag stayed at zero because **lag measures commits, not outcomes**; the consumer was "keeping up" at discarding data. The failed futures were never inspected, so there was not even an error log.

**`concurrency = 32` on 8 pods:** each pod starts 32 consumer threads, 256 group members for 64 partitions. 192 sit idle holding connections and making every rebalance bigger (01). Total members across all pods should not exceed the partition count: 8 pods x 8 = 64.

**Sharing one `KafkaConsumer` across threads:** the consumer is not thread-safe and detects concurrent use, throwing `ConcurrentModificationException` ("KafkaConsumer is not safe for multi-threaded access"). The supported models are one consumer per thread, or one polling thread that hands records to workers and alone calls `poll`, `pause`, `resume`, and `commit`.

**Correct shape** (section 4.1): a batch listener that issues the async writes with a semaphore bounding in-flight requests, then **waits for all of them** before returning. Success → the container commits the batch. Any failure or timeout → the exception propagates, the error handler redelivers the batch, and idempotent writes make the redelivery safe. The wait must fit inside `max.poll.interval.ms` (500 records at Cassandra speeds takes well under a second; the 20 s timeout is the ceiling). Alert on write error rate and on event-time freshness in the store, since lag alone proved to be blind.

#### J4. Adapter for versioned events

**What Avro resolution absorbs** (reader schema differs from writer schema): added fields with defaults, removed fields, field reordering, numeric promotion (`int` → `long` → `float` → `double`), and renames **if the reader declares an alias**.

**What it cannot absorb: meaning.** `timestamp` (seconds) and `viewedAtMs` (milliseconds) are both `long`. No schema rule knows that one must be multiplied by 1,000. An alias from `viewedAtMs` to `timestamp` would resolve cleanly and produce dates in January 1970. Split or merged fields, changed units, changed enum semantics, and changed defaults are all semantic changes.

**Design** (section 2): handlers depend on a domain record, `ProfileView`. One `ProfileViewAdapter` per semantic version converts the wire record to it. This is the Adapter pattern in its plain form: an incompatible interface (each wire version) is converted to the interface the client expects. Benefits: version knowledge is in one place; handlers and tests never see Avro; adding v3 is a new class; the same adapters run in the stream projector and in the lake backfill job (K8), so both produce identical rows.

**Selecting the adapter:** consume as `GenericRecord` without a reader schema, so each record arrives with its **writer** schema. The schema carries a custom property, `semanticVersion`, which changes only when meaning changes (structural additions keep the number). Alternatives: map registry schema ids to adapters (precise, but ids differ between registry environments) or carry the version in a Kafka header (works, but is detached from the schema and easy to forget). Unknown version → fail loudly and stop, do not guess.

Rule for producers: a semantic change is a **new field** (or a new event type), never a reinterpretation of an existing one. The old field stays, deprecated, until no retained data or consumer needs it.

#### J5. Generated classes and deploy order

With `specific.avro.reader=true`, the reader schema is the one compiled into the consumer's class (v2); the writer schema (v3) is fetched by id; Avro resolves between them.

1. **Optional field added:** ignored by the v2 reader. No effect.
2. **New enum symbol `QR_CODE`:** the v2 reader has no such symbol. If the reader's enum declares a `default` (supported from Avro 1.9), the value resolves to that default. Without one, decoding **fails** with a type exception for every record carrying the new symbol. This is why every enum should have an `UNKNOWN` default from day one, and why adding a symbol is forward-incompatible otherwise.
3. **Field dropped that the reader declares without a default:** resolution fails for **every** v3 record — the reader has nothing to put in the field.

**Deploy order:**
- `BACKWARD` (new schema can read old data) protects consumers that upgrade to the new schema: **upgrade consumers first**, then producers.
- `FORWARD` (old schema can read new data) protects consumers still on the old schema: **producers may go first**.
- `FULL` allows either order, which is the only sane contract when producers and consumers belong to different teams with independent release trains.

**Where failures go:** to the error-handling deserializer and then the configured recoverer (04). But dead-lettering is designed for the occasional bad record. A schema break makes **every** record fail: you would move a day of traffic into a dead-letter topic at full speed, scrambling order and creating a second recovery project. For a systematic failure the right reaction is to **stop** (pause the container on a failure-rate threshold), page, and fix the reader or roll back the writer; the events are safe in the log.

#### J6. [Staff] The tracking library as a product

- **Send behaviour:** asynchronous, bounded buffer, a tiny `max.block.ms`, metadata warmed at startup. An analytics event is never allowed to add latency or an exception to a user request; under broker trouble it is dropped and **counted**. Billing-tier events use a different API that returns a future and forces the caller to handle failure.
- **Envelope:** required header fields on every event — `eventId`, event time, emitting service and version, data centre, member id where applicable, and the schema's semantic version. These make dedup, audit (A4), tracing, and lineage possible without per-team conventions.
- **Registration:** `auto.register.schemas=false`, enforced by the library, not by documentation. Schemas live in a repository with code owners; CI runs the compatibility check against the registry and registers on merge. The global mode is `FULL_TRANSITIVE` and subject-level overrides require platform approval and expire.
- **Lint rules in CI:** every new field has a default; every enum has an `UNKNOWN` default symbol; no field is reused with a new meaning; personal-data fields are tagged (so erasure and access controls can be automated); the key field is declared.
- **Topic provisioning:** through a self-service API that fixes partition count, key, retention, and owner. No ad-hoc `--alter` (K5).
- **Deprecation:** a field or topic is removed only after the registry and consumer metrics show no reader, and after it has aged out of retention **and** been migrated in the lake.
- **Observability:** per-topic produce, drop, and error counters from the library; audit completeness per tier; consumer-facing data-quality checks (null rate and range per field) that would have caught K2 in minutes.
- **Upgrades:** the library is versioned with a supported window; an old version past the window fails the build, not production.

### Database, transactions, and Kafka

#### K1. Compatibility modes

`BACKWARD`: the **new** schema can read data written with the old one. `FORWARD`: the **old** schema can read data written with the new one. `FULL`: both.

| Change | BACKWARD | FORWARD | FULL |
|---|---|---|---|
| Add a field with a default | Pass | Pass | Pass |
| Add a field without a default | **Fail** (new reader has nothing to fill for old data) | Pass | Fail |
| Remove a field that had no default | Pass | **Fail** (old reader requires it) | Fail |
| Remove a field that had a default | Pass | Pass | Pass |
| Rename a field | Behaves as remove + add: fails unless defaults or reader aliases cover both directions. Treat as breaking | Same | Fail in practice |
| Widen `int` to `long` | Pass (promotion) | **Fail** (old `int` reader cannot read `long`) | Fail |
| Add an enum symbol | Pass | **Fail** unless the old reader's enum has a default | Fail unless defaulted |

So under `FULL` the safe vocabulary is small: add or remove **optional** fields (those with defaults). Everything else is done by adding a new field and deprecating the old one.

**Transitive.** The non-transitive modes check only against the **previous** version. v1 → v2 can pass and v2 → v3 can pass while v3 cannot read v1. Example under `BACKWARD`: v2 adds field `x` with a default (passes); v3 removes the default from `x` (passes against v2, because all v2 data contains `x`); but v1 data has no `x` and v3 has no default for it, so v3 cannot read v1. With 7 days in Kafka and 5 years in the lake, a replaying consumer on the latest schema **will** meet v1 data. `BACKWARD_TRANSITIVE` guarantees the newest schema reads every earlier version; `FULL_TRANSITIVE` adds that every older reader can read the newest data.

**Global default: `FULL_TRANSITIVE`.** Independent deploy order plus replay over arbitrary history. Teams that find it restrictive are usually trying to make a semantic change, which should be a new field anyway.

#### K2. A breaking change in production

**Detection in minutes:**
- A data-quality monitor on the projector: fraction of events with a zero/absent viewer id, per schema id. It goes from 0% to 100% for the new id at the moment of the deploy.
- Registry audit: an alert on any subject whose compatibility is set below the global default, and on every new schema version (who, when, diff).
- The projector should not have written the rows at all: a missing mandatory field must be a hard failure (adapter throws, consumer stops), not a default of zero. Defaulting silently converted a loud incident into six hours of corruption.

**Recovery:**
1. **Stop the bleeding.** Pause the WVYP projector. Events are safe in the topic for 7 days.
2. **Restore the contract.** Set the subject back to `FULL_TRANSITIVE`. The offending schema stays registered (its id is in six hours of data). The producer team ships a corrected schema; the registered bad version is what the adapter must handle.
3. **Teach the reader.** Add an adapter for that semantic version that reads `viewerMemberId`. Deploy. No data was lost: the events have the right values under a new name.
4. **Repair the store.** The bad rows have a wrong clustering key component (`viewer_id = 0`), so reprocessing does not overwrite them — it writes correct rows **beside** them. Either delete rows with `viewer_id = 0` for the affected days, or rebuild those days into a new table version and switch (K6). The second is safer and leaves an escape route.
5. **Replay** the six hours with a new consumer group from a timestamp before the deploy.
6. **Verify** counts per hour against the audit counts for the topic, then switch the alias.
7. Fix the lake too: the sink may have written the six hours with a null column; reconcile the table schema and backfill.

**Prevention:** only the platform can change subject-level compatibility; CI-only registration; the lint rule that renames are add-plus-deprecate; mandatory-field validation in adapters; the data-quality monitor.

#### K3. Compaction semantics

**Guarantees:**
- For each key **within a partition**, at least the most recent record is retained. A reader that consumes from the beginning to the end will see, for every key, a final value equal to the latest.
- Record **order** within the partition is preserved, and **offsets never change**. Compaction removes records; survivors keep their offsets, so the offset sequence has gaps.
- A reader positioned at an offset that has since been cleaned simply resumes at the next surviving record.

**Not guaranteed:**
- **Uniqueness.** A compacted topic is not a deduplicated table. The active segment is never cleaned, and older segments are cleaned only when the cleaner decides they are dirty enough. A reader commonly sees several values for a key and must apply them in order, last one wins.
- **Timeliness.** Without a bound, a superseded value can sit on disk indefinitely on a quiet partition.
- **Cross-partition anything.** "Latest per key" is per partition (see K5).

**Controls:**
- `cleanup.policy=compact` (or `compact,delete` to also expire by time/size).
- `min.cleanable.dirty.ratio`: how much of the log must be uncleaned before the cleaner runs. Lower means fresher and more I/O.
- `min.compaction.lag.ms`: minimum age before a record may be cleaned, so slow readers still see intermediate values for a while.
- `max.compaction.lag.ms`: maximum time a record may remain uncleaned — the setting that bounds how long superseded (or deleted) data lingers.
- `segment.ms` / `segment.bytes`: only **closed** segments are eligible, so on a low-volume topic a large segment that never rolls is never cleaned.
- `delete.retention.ms`: how long a tombstone survives after cleaning.

**Tombstones:** a record with a null value marks the key deleted. The cleaner removes earlier values for the key, keeps the tombstone for `delete.retention.ms` so that readers can observe the deletion, and then removes the tombstone as well.

**Null keys:** compaction needs a key. A record with a null key is rejected by the broker on a compacted topic.

**Operations:** the log cleaner is a background thread. If it dies or marks a partition uncleanable, the topic grows without bound and nothing else complains. Monitor the cleaner's health metrics (time since last run, uncleanable partition count) and the on-disk size of compacted topics.

#### K4. Deleted members who come back

**The paused consumer.** It had already consumed the member's settings value, then was offline for two days. In that time the tombstone was written, the cleaner removed the old value, and — with `delete.retention.ms` at its 24-hour default — removed the tombstone too. When the consumer resumes, there is no record for that key between its position and the end. It never sees the delete and keeps the member in its local state forever. Rule: `delete.retention.ms` must exceed the longest time any consumer can be behind; a consumer that has been offline longer must **discard its state and re-bootstrap from offset zero**.

**The new instance.** Two likely causes:
- It began serving **before finishing the bootstrap**. Reading from the beginning, it met the member's old value (still present in an uncleaned or active segment) and had not yet reached the tombstone further along. Compaction does not promise a reader sees only the latest.
- The partition count was changed at some point (K5), so the old value sits in one partition and the tombstone was written to another. The old value is "latest" in its partition and will never be cleaned. Any full read resurrects it.

**Correct bootstrap:** on assignment, record each partition's end offset, seek to the beginning, consume until the recorded end offsets are reached, applying values and tombstones in order — and only then mark the instance ready and start processing the event stream. Kafka Streams' table restoration does this; a hand-rolled consumer must do it explicitly. Keep consuming afterwards for updates.

**Guaranteeing 30-day erasure:**
- Write the tombstone on deletion (same key, same partitioner).
- Set `max.compaction.lag.ms` (7 days here) and a bounded `segment.ms`, so the old value is physically removed within about a week even on a quiet partition.
- Set `delete.retention.ms` (14 days) so all consumers observe the deletion; alert on any consumer further behind than that.
- Total worst case: 7 + 14 = 21 days, inside the 30-day requirement.
- Derived stores must **act** on the tombstone (delete their rows), and the lake needs its own deletion job; compaction only cleans the topic.
- Never change the partition count of this topic.

#### K5. Partition-count change

The default partitioner sends a keyed record to `hash(key) % partitionCount`. Changing the count changes the mapping for most keys. Existing records are **not moved**.

- **Existing data:** stays where it is. Viewer 42's history is in partition 10; new events go to, say, partition 74.
- **Per-key ordering:** broken across the boundary. A consumer may read new events on partition 74 before it has drained old ones on partition 10. Anything that assumed order (01's version guard exists for this reason) or that held per-partition state for a key is now wrong.
- **The join:** it relied on co-partitioning — same key, same partitioner, same count, so the instance holding events for viewer 42 also holds viewer 42's setting. If both topics are altered identically, new records line up but **old settings records remain in their old partitions**, owned by different instances: lookups miss, and viewers in private mode are shown as public. If only one topic is altered, nothing lines up at all.
- **The compacted topic:** fundamentally broken. A key's old value remains in the old partition, where it is still "the latest for that key in this partition" and is never cleaned. Updates and tombstones go to the new partition. A full read sees both with no defined order between partitions: stale values resurrect, deletions do not take effect (K4), and the erasure guarantee is void.
- **Consumers:** every group rebalances; lag and offsets for the new partitions start from the group's `auto.offset.reset` policy — with `latest`, records produced to new partitions before the consumer discovers them are skipped.

**No undo:** partition count cannot be decreased. The only way back is a new topic.

**Safe procedures:**

(a) Ordinary event topic, when order or keyed state matters:
1. Create a **new topic** with the target count.
2. Switch producers to the new topic (all at once per key space, or with a dual-publish window if consumers can dedupe by `eventId`).
3. Consumers **drain the old topic to its end**, then move to the new one. For order-insensitive, idempotent consumers such as WVYP, reading both concurrently is fine.
4. Retire the old topic after retention.
If nothing depends on key placement (no ordering, no keyed state, no joins), an in-place increase is acceptable — after confirming that for every consumer group, in a quiet period, with consumers on `earliest`.

(b) Compacted topic:
1. Create a new compacted topic with the target count.
2. Run a copy job that reads the old topic fully and **re-produces every surviving record by key** into the new one (so placement is correct under the new count); or regenerate from the source-of-truth database.
3. Switch writers, let the copy catch up, verify key counts and a sample of values.
4. Consumers re-bootstrap from the new topic.
5. Change the event topic the same way if the join requires matching counts.

**Design answer:** choose partition counts at creation with years of headroom (A2), and make `--alter --partitions` unavailable outside the platform team.

#### K6. Reprocessing from offsets

**Two ways to replay:**

| | Reset the live group in place | New group into a new table (blue/green) |
|---|---|---|
| How | Stop consumers; reset offsets by timestamp; restart | Deploy the fixed projector with a new `group.id` writing to `..._v8`, starting from the chosen timestamp |
| Serving during replay | The store is being rewritten under readers; freshness regresses while the group works through the backlog | Old table serves untouched; live traffic is still projected into it |
| Wrong **values** on correctly keyed rows | Fixed (upsert overwrites) | Fixed |
| **Spurious rows** (wrong key, rows that should not exist) | **Left behind**: an upsert never deletes | Absent: the new table only contains what the fixed code writes |
| Rollback | None | Flip the alias back |
| Cost | None extra | Double storage and write load for the duration |

For this incident (wrong `source` value, same primary key) an in-place replay would work. Prefer blue/green anyway unless storage forbids it: it is verifiable and reversible, and it is the same procedure every time. For a time-range repair, the new table can be seeded by copying unaffected days and replaying only the bad range.

**Broker impact.** Live consumers read the tail, which is in the page cache. A replay reads three-day-old segments from **disk**, at whatever speed the consumer can pull. That saturates disk I/O and pushes hot pages out of the cache, so live producers see slower replication and live consumers start hitting disk too. Protections: a byte-rate **quota** on the replay's client id; run off-peak; read from the aggregate cluster or a less loaded replica where possible; for long ranges read from the lake instead (K8).

**Suppressing side effects.** The projection is idempotent; the notification is not. Options, in order of preference:
1. Notifications are produced by a **different consumer group** from the projection. Replaying the projector then cannot notify anyone.
2. If one component does both, a replay mode (set by the replay group's configuration) disables side-effecting handlers.
3. Belt and braces: the notification service dedupes on `eventId` and ignores events older than a threshold.

**Duration.** 3 days x 600 million = 1.8 billion events. Decode is cheap; Cassandra writes bound throughput. At 150,000 writes/s (64 partitions, bounded async writes, under a quota that protects the brokers): 1.8e9 / 150,000 = 12,000 s, about **3.3 hours**, plus the live stream continuing at 7,000/s. Then verification and the switch.

#### K7. Idempotent projection

**Key.** `PRIMARY KEY ((viewee_id, day), viewed_at, viewer_id)`. Every component comes from the event, so the same event always writes the same row, and a duplicate is an overwrite with identical content. `event_id` is stored for tracing; if two distinct views by the same viewer in the same millisecond must both survive, add `event_id` as a final clustering column.

**Old-after-new.** Writes use `USING TIMESTAMP <event time in microseconds>`. Cassandra resolves conflicting cells by write timestamp, so an older event replayed after a newer correction cannot overwrite it, regardless of arrival order. Without this, the store would reflect processing order — different on every replay.

**Counters are the trap.** `UPDATE ... SET views = views + 1` is not idempotent: every redelivery, retry after a timeout (the outcome of a timed-out counter write is unknown), and replay inflates it, and there is no way to tell afterwards by how much. Instead:
- Derive counts from the rows (bounded per `(viewee, day)` partition), or
- Maintain `profile_view_counts` with a job that **recomputes and overwrites** each `(viewee, day)` from the rows — `SET views = :n` is idempotent — or
- For unique viewers at scale, keep a mergeable sketch (HyperLogLog) per day and overwrite it.

**TTL from event time.** A table-level TTL counts from the **write**. A view from 60 days ago replayed today would live another 90 days. Compute the remaining lifetime per write: `ttl = (viewedAt + 90 days) − now`; skip the write when it is not positive (section 4.1). Rebuilt and original stores then expire identically.

**The million-view profile.** A `(viewee, day)` partition with a million rows at about 100 bytes is roughly 100 MB, at the edge of what Cassandra handles comfortably, and page reads over it get slow. Options: an hourly bucket in the partition key for profiles flagged as hot (the read path consults the flag); or a product cap — nobody scrolls a million viewers, so keep the most recent N rows per day and rely on the counts table for totals. Note the hot profile is a **storage** hot spot only; the Kafka side is uniform because of the viewer key (A1).

**Privacy deletions.** A tombstone for a member on the settings topic triggers deletes of that member's rows as viewer and as viewee. Deleting "as viewer" needs a second table keyed by viewer (`profile_views_by_viewer`) written by the same idempotent path — plan for it up front.

#### K8. [Staff] Full rebuild beyond Kafka retention

**Sources.** Kafka has the last 7 days; the lake has everything, typically complete up to some hours ago. Rebuild = **lake backfill for history + Kafka for the tail**.

**Stitching.**
1. Pick a cutover instant `T` that the lake has fully and verifiably landed (audit completeness for all buckets before `T` is 100%, A4) — for example midnight two days ago.
2. Start the new-table projector with a new group id from the Kafka offsets for `T − 1 hour` (`offsetsForTimes`). It keeps running and stays current.
3. Run the batch backfill from the lake for event time in `[now − 90 days, T)`.
4. The one-hour overlap is deliberate. Overlap is harmless because both paths write the same primary key with the same event-time timestamp and TTL; a **gap** would be silent loss. Always overlap.
5. Both paths must use the **same adapters and the same row-building code** (J4). Package them as a library used by the Spring projector and the Spark job; otherwise the two halves of the table disagree subtly.

**Time budget.** 54 billion rows. At 250,000 rows/s of sustained Cassandra ingest: 54e9 / 250,000 = 216,000 s = **60 hours, 2.5 days**, leaving a day and a half of the 4-day budget for verification and reruns. To get that rate without hurting the serving cluster: write to the new table on capacity added for the rebuild, throttle by cluster latency, process newest days first (so the store is useful early), or generate SSTables offline and bulk-load them, which bypasses the write path's coordination cost. The Kafka tail (7 days = 4.2 billion events at 150,000/s) takes under 8 hours and runs in parallel.

**Verification before cutover.**
- Row counts per day against the audit counts for the topic and against the lake.
- Per-day checksums over a sampled set of viewees, old table versus new, for days known to be good.
- Shadow reads: the API reads both tables for a percentage of requests and logs differences.
- Explicit checks for the original corruption.

**Cutover.** Flip the table alias in configuration (a percentage ramp, then 100%). Keep the old table and its projector for a rollback window; then drop. The live projector group for the new table is already current, so there is no freshness gap.

**Designed in advance:**
- Versioned table names and an alias, so "new table" is routine.
- Adapters shared by stream and batch.
- Event-time write timestamps and TTLs, so a rebuilt store is indistinguishable from the original.
- The lake retains raw events with their original schema ids, under transitive compatibility (K1), so five-year-old data is still readable.
- Stamped facts in events instead of replay-time joins (A5).
- Spare write capacity, quotas, and a **rehearsed** runbook: rebuild one day's data every quarter and time it.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Consumers fail right after a producer deploy | Incompatible schema change (field dropped, enum symbol added without default) | `FULL_TRANSITIVE`, CI-only registration, enum defaults; stop the consumer rather than dead-letter the stream |
| Dates in 1970 or zeroed ids after a "rename" | Semantic change that schema resolution cannot see | New field plus deprecation; Adapter per semantic version; mandatory-field validation |
| A branch build changed a production schema | `auto.register.schemas=true` | Set it to `false`; register in CI |
| New pods cannot produce during a registry outage | Cold schema-id cache | Resolve ids at startup and gate readiness |
| Every old event undecodable | `_schemas` topic lost its compaction policy or was truncated | Protect, monitor, and back up the registry's topic |
| 70% of consumer CPU in Avro | Decoding all fields, `Utf8` to `String`, `toString()` | Projected reader schema, specific records, lazy logging |
| Zero lag but missing rows | Offsets committed before async writes completed | Await writes before returning; bounded in-flight; alert on freshness |
| Deleted key reappears | Reader served before reaching the end; or tombstone expired while a consumer was offline | Bootstrap to end offsets; `delete.retention.ms` above the longest outage; re-bootstrap if exceeded |
| Old value never compacted away | Quiet partition with an unrolled segment; or partition count was changed | `max.compaction.lag.ms`, `segment.ms`; never alter partitions on a compacted topic |
| Join misses after adding partitions | Key-to-partition mapping changed; co-partitioning lost | New topic and re-key copy; fix partition counts at creation |
| Replay left wrong rows behind | Upserts overwrite, they do not delete | Rebuild into a new table version and switch |
| Live traffic slows during a replay | Historical reads from disk evict the page cache | Quotas, off-peak, replay from lake |
| Replay changed who is anonymous | Join against current settings instead of settings at event time | Stamp the fact in the event |
| Counts inflated after redelivery | Increment-style counters | Recompute and overwrite, or sketches |
| Rebuilt rows outlive the window | TTL counted from write time | TTL and write timestamp from event time |
| Offsets "wrong" after data-centre failover | Offsets are per cluster | Seek by timestamp or translated checkpoints; idempotent writes |
