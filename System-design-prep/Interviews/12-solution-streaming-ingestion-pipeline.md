# 12 — Solution: Streaming Ingestion into a Data Lake (Cloudera)

Staff-level reference guide for `12-problem-streaming-ingestion-pipeline.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Workers consume one topic per table, run each record through a decode-validate-transform pipeline, and append rows to a bounded set of open Parquet writers. Data files are written straight to their final location but are invisible until a table snapshot references them. Once per commit interval each worker closes its writers and sends a report (files plus the Kafka offset ranges they cover) to a single commit coordinator, which commits all reports for a table in **one atomic snapshot whose summary also records the consumed offsets**. The table, not Kafka's `__consumer_offsets`, is the source of truth for where to resume, and the coordinator accepts a report only if its offset ranges are contiguous with what the table already holds. That one rule gives exactly-once, makes duplicate reports and zombie workers harmless, and keeps file and snapshot counts low. Memory is governed by a byte budget over open writers, late data is bounded explicitly, and anything undecodable goes to a quarantine path with enough metadata to replay it.

---

## 1. High-level design

```
 Producers (Avro + schema id)                     Schema Registry
        |                                               ^
        v                                               | schemas cached by id
 +------------------------------+                       |
 | Kafka: one topic per table   |                       |
 | ~600 partitions, RF=3, 72 h  |                       |
 +--------------+---------------+                       |
                | poll (offsets seeked from the table)  |
                v                                       |
 +-------------------------------------------------------------+
 | Ingest workers (Spring Boot, Java 21), 40 pods              |
 |  Pipeline: decode -> validate -> transform -> partition     |
 |  Sink (Template Method): bounded open Parquet writers       |
 +----+-------------------------+--------------------------+---+
      | data files (invisible   | WorkerReport             | rejected records
      | until committed)        | (files + offset ranges)  v
      v                         v                    +-------------+
 +-----------------+   +------------------+          | DLQ topic   |
 | HDFS / object   |   | ingest.control   |          | -> quarantine
 | storage         |   | (Kafka topic)    |          |    table    |
 +--------+--------+   +--------+---------+          +-------------+
          ^                     v
          |            +-------------------------+     ingest.results
          |            | Commit coordinator      |---> (Committed / Rewind)
          |            | one active instance     |     back to workers
          |            +-----------+-------------+
          |                        | atomic snapshot commit:
          |                        | new files + offsets in the summary
          |                        v
          |            +-------------------------+
          +------------| Table catalog (Iceberg  |<---- Impala / Spark / Trino
                       | tables, Hive Metastore) |      read a snapshot
                       +-----------+-------------+
                                   ^
                       +-----------+-------------+
                       | Maintenance (Spark):    |
                       | compaction, snapshot    |
                       | expiry, orphan cleanup, |
                       | manifest rewrite        |
                       +-------------------------+
```

### Write flow

1. On partition assignment, a worker reads the table's committed offsets (from the latest snapshot summary that carries them) and **seeks** each partition there. Kafka's committed group offsets are ignored for correctness.
2. `poll()` returns a batch. Each record passes through the pipeline. Rejected records are produced to the dead-letter topic; accepted rows go to the Parquet writer for their table partition (event-time hour or day).
3. The sink enforces a memory budget and a cap on open writers; it rolls the largest writers early when the budget is exceeded.
4. Every commit interval (60 s for hot tables) the worker closes all writers and publishes one `WorkerReport` per table to `ingest.control`: the list of files and, for each Kafka partition, the half-open offset range `[start, end)` those files cover. It keeps consuming into new writers.
5. The coordinator validates each report (every range must start exactly at the table's committed-or-pending offset for that partition), then performs **one** append commit per table containing all accepted files and the updated offset map.
6. The coordinator publishes `Committed` or `Rewind` to `ingest.results`. On `Rewind` a worker drops its open writers and seeks to the table's offsets.
7. After a successful commit the workers also commit offsets to Kafka, purely so that standard lag tooling works.

### Read flow

1. A query engine asks the catalog for the table's current metadata pointer and plans against that snapshot's manifests.
2. Partition and column statistics in the manifests prune files; the engine reads only the surviving Parquet files.
3. A commit or compaction that lands mid-query does not affect it: the query keeps reading the snapshot it planned against.

---

## 2. Low-level design

### Contracts

Control-plane messages (Avro on Kafka; shown as JSON):

```json
// ingest.control, key = table name
{ "reportId": "uuid", "workerId": "ingest-17", "table": "events.page_view",
  "createdAt": "2026-11-30T18:04:00Z",
  "ranges": [ { "topic": "page_view", "partition": 12, "start": 88120000, "end": 88175500 },
              { "topic": "page_view", "partition": 13, "start": 90210400, "end": 90266010 } ],
  "files":  [ { "path": "hdfs://lake/events/page_view/data/event_hour=2026-11-30-18/ingest-17-0000931.parquet",
                "partitionPath": "event_hour=2026-11-30-18", "sizeBytes": 402113331, "recordCount": 4810022 } ] }

// ingest.results, key = workerId
{ "reportId": "uuid", "table": "events.page_view", "outcome": "COMMITTED", "snapshotId": 7712340091 }
{ "reportId": "uuid", "table": "events.page_view", "outcome": "REWIND",
  "reason": "range page_view-12 starts at 88120000, table is at 88175500" }
```

Admin REST (operators only):

```
GET  /v1/tables/{table}/status
200: { "table": "...", "freshnessSeconds": 71, "lagSeconds": 44, "retentionHeadroomHours": 71.2,
       "openWriters": 6, "quarantinedLastHour": 12, "lastSnapshotId": 7712340091 }

POST /v1/backfills
Body: { "table": "events.purchase", "fromIngestTime": "2026-11-30T02:00:00Z",
        "toIngestTime": "2026-11-30T08:00:00Z", "pipelineVersion": "2026.11.30-2", "maxBytesPerSecond": 100000000 }
202: { "backfillId": "bf_0193", "state": "PLANNED", "ranges": [ ... per-partition offset ranges ... ] }

POST /v1/quarantine/{table}/replay     # re-inject quarantined records after a fix
```

### Table definitions

```sql
-- Hot table (Spark SQL DDL for an Iceberg table)
CREATE TABLE lake.events.page_view (
    event_id          STRING     NOT NULL,
    event_time        TIMESTAMP  NOT NULL,
    tenant_id         BIGINT     NOT NULL,
    user_id           BIGINT,
    url               STRING,
    properties        MAP<STRING, STRING>,
    -- lineage columns: make every row traceable to its source record
    _kafka_partition  INT        NOT NULL,
    _kafka_offset     BIGINT     NOT NULL,
    _ingest_time      TIMESTAMP  NOT NULL,
    _pipeline_version STRING     NOT NULL
)
USING iceberg
PARTITIONED BY (hours(event_time))               -- cold tables: days(event_time)
TBLPROPERTIES (
    'write.format.default'                   = 'parquet',
    'write.parquet.compression-codec'        = 'zstd',
    'write.target-file-size-bytes'           = '536870912',   -- 512 MB
    'write.parquet.row-group-size-bytes'     = '134217728',   -- 128 MB
    'commit.retry.num-retries'               = '4',
    'history.expire.max-snapshot-age-ms'     = '259200000',   -- 3 days
    'history.expire.min-snapshots-to-keep'   = '100',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max'   = '100'
);

-- Sort order applied by compaction, not by the streaming writers:
ALTER TABLE lake.events.page_view WRITE ORDERED BY tenant_id, event_time;

-- Quarantine: one table for all event types, partitioned by day and source topic
CREATE TABLE lake.ops.quarantine (
    source_topic      STRING    NOT NULL,
    kafka_partition   INT       NOT NULL,
    kafka_offset      BIGINT    NOT NULL,
    kafka_timestamp   TIMESTAMP NOT NULL,
    schema_id         INT,
    reason_code       STRING    NOT NULL,      -- NO_MAGIC_BYTE, UNKNOWN_SCHEMA, INCOMPATIBLE_TYPE, NULL_REQUIRED, TOO_LARGE
    reason_detail     STRING,
    payload           BINARY    NOT NULL,      -- original bytes, untouched
    quarantined_at    TIMESTAMP NOT NULL
)
USING iceberg
PARTITIONED BY (days(quarantined_at), source_topic);
```

There are no secondary indexes in a lake table. The equivalents are the **partition spec** (coarse pruning), per-file **column min/max statistics** in the manifests (fine pruning), and the **sort order** that makes those statistics selective. The lineage columns are the "index" for reprocessing (K7).

Offsets are stored in the snapshot summary of every ingest commit:

```
ingest.offsets = {"page_view":{"12":88175500,"13":90266010, ...}}
ingest.coordinator-epoch = 418
```

### Key classes: Pipeline and Template Method

```java
/** Pipeline: each stage maps a record to an accepted value or a rejection. Stages never throw for bad data. */
public sealed interface StageResult<T> permits StageResult.Ok, StageResult.Rejected {
    record Ok<T>(T value) implements StageResult<T> {}
    record Rejected<T>(ReasonCode code, String detail) implements StageResult<T> {}
}

@FunctionalInterface
public interface Stage<I, O> {
    StageResult<O> apply(I input, RecordContext ctx);      // ctx: topic, partition, offset, timestamp, table

    default <R> Stage<I, R> then(Stage<O, R> next) {
        return (in, ctx) -> switch (apply(in, ctx)) {
            case StageResult.Ok<O> ok -> next.apply(ok.value(), ctx);
            case StageResult.Rejected<O> r -> new StageResult.Rejected<>(r.code(), r.detail());
        };
    }
}

// Assembled once per table:
Stage<byte[], LakeRow> pipeline =
        new AvroDecodeStage(schemaCache)                   // NO_MAGIC_BYTE, UNKNOWN_SCHEMA
            .then(new SchemaReconcileStage(tableSchemas))  // evolve table or INCOMPATIBLE_TYPE
            .then(new ValidateStage())                     // NULL_REQUIRED, TOO_LARGE, event_time sanity
            .then(new TransformStage(pipelineVersion))     // business transforms, lineage columns
            .then(new PartitionStage());                   // computes the table partition key

/** Template Method: the commit skeleton is fixed; storage specifics are the abstract steps. */
public abstract class LakeSink {
    private final Map<PartitionKey, OpenWriter> open = new LinkedHashMap<>(16, 0.75f, true);  // access order = LRU
    private final List<FileMeta> closedFiles = new ArrayList<>();
    private final OffsetRanges ranges = new OffsetRanges();
    private final MemoryBudget budget;
    private final int maxOpenWriters;

    public final void write(LakeRow row, RecordContext ctx) throws IOException {
        OpenWriter w = open.get(row.partitionKey());
        if (w == null) {
            if (open.size() >= maxOpenWriters) rollEldest();              // LRU: late partitions get evicted first
            w = openWriter(row.table(), row.partitionKey());              // abstract step
            open.put(row.partitionKey(), w);
        }
        w.append(row);
        ranges.advance(ctx.topicPartition(), ctx.offset());
        if (w.lengthBytes() >= targetFileSize()) roll(row.partitionKey());
        while (budget.exceeded(bufferedBytes())) rollLargest();           // memory, not time, forces a flush
    }

    /** Phase one of the two-phase commit. Fixed order: close everything, then describe exactly what was closed. */
    public final WorkerReport prepareCommit(String table) throws IOException {
        for (PartitionKey k : List.copyOf(open.keySet())) roll(k);
        WorkerReport report = new WorkerReport(UUID.randomUUID(), table, ranges.snapshotAndReset(),
                                               List.copyOf(closedFiles));
        closedFiles.clear();
        return report;
    }

    /** Rebalance or Rewind: forget everything not yet reported. Files left behind are orphans, cleaned later. */
    public final void abort() {
        open.values().forEach(this::abortQuietly);                         // abstract step
        open.clear(); closedFiles.clear(); ranges.reset();
    }

    private void roll(PartitionKey k) throws IOException {
        closedFiles.add(closeWriter(open.remove(k)));                     // abstract step: flush footer, fsync/close
    }

    protected abstract OpenWriter openWriter(TableId table, PartitionKey key) throws IOException;
    protected abstract FileMeta closeWriter(OpenWriter writer) throws IOException;
    protected abstract void abortQuietly(OpenWriter writer);
    protected abstract long targetFileSize();
    // rollEldest(), rollLargest(), bufferedBytes() omitted: iterate `open`
}

final class IcebergParquetSink extends LakeSink { /* writes into the table's data location */ }
final class RawArchiveSink     extends LakeSink { /* length-prefixed original bytes, for replay beyond retention */ }
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Table format | Apache Iceberg | Atomic multi-file commits, snapshot isolation for readers, schema evolution by field id, hidden partitioning, a place to store offsets atomically | **Plain Hive directory tables**: commit is a set of renames, not atomic across partitions; readers see partial state; schema changes are by position or name and fragile. **Delta Lake / Hudi**: both viable; Iceberg fits the Cloudera engine set (Impala, Spark, Hive, Flink) |
| File format | Parquet + zstd | Columnar scans, good compression (about 5x here), statistics for pruning | **Avro files**: cheap to write, slow to query; right for the raw archive only. **ORC**: fine technically; Parquet has broader engine support |
| Storage | HDFS (erasure coded for cold data) or an S3-compatible store (Ozone, S3) | Capacity at petabyte scale | Choice is environmental. The design does not depend on atomic rename, so either works (K3) |
| Ingestion engine | Purpose-built worker described here, **or** Flink / Kafka Connect with an Iceberg sink | Kafka-to-table with exactly-once | See A1: in production, adopt an existing sink unless you have a concrete reason. This guide designs the mechanism because that is what the interview probes and what those sinks implement |
| Commit topology | Central coordinator, one commit per table per interval | Avoids optimistic-commit contention and snapshot explosion from 40 independent committers | **Every worker commits**: thousands of snapshots per table per day, retry storms on the catalog, many more small manifests |
| Offsets | In the table snapshot summary | Makes "files visible" and "offsets advanced" one atomic fact | **Kafka `__consumer_offsets`**: a second system, so a dual write (K1) |
| Event bus | Kafka, topic per table, no key (sticky partitioning) | Even load, independent scaling and isolation per table | **Shared firehose topic**: one bad schema or hot type affects everything; per-table offsets become awkward |
| Schema management | Schema registry with `FULL_TRANSITIVE` on lake-bound subjects | Old and new data stay mutually readable for years | **No registry / JSON**: types discovered at query time; evolution becomes archaeology |
| Maintenance | Scheduled Spark procedures (compaction, expiry, orphan removal, manifest rewrite) | Small files and metadata growth | Doing compaction inline in the ingest path couples freshness to rewrite cost |
| Runtime | Java 21, G1 (throughput-oriented settings) | Batch-style allocation with no pause SLA | ZGC buys pause times this workload does not need, at a throughput and memory cost (contrast topic 08) |

---

## 4. Production code and configuration

### 4.1 Worker loop: single-threaded per task, offsets from the table, storage failures do not block polling

```java
public final class IngestTask implements Runnable, ConsumerRebalanceListener {
    private final KafkaConsumer<byte[], byte[]> consumer;       // not thread-safe: owned by this thread only
    private final Stage<byte[], LakeRow> pipeline;
    private final LakeSink sink;
    private final TableOffsets tableOffsets;                    // reads the snapshot summary
    private final ControlChannel control;                       // producer to ingest.control, reader of ingest.results
    private final QuarantineProducer quarantine;
    private final String topic, table;
    private final Duration commitInterval;
    private Instant nextCommit = Instant.now();
    private boolean degraded = false;                           // storage unavailable
    private volatile boolean running = true;

    @Override public void run() {
        consumer.subscribe(List.of(topic), this);
        while (running) {
            ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofMillis(200));   // always keep polling
            try {
                if (control.rewindRequested(table)) { rewind(); continue; }
                if (degraded) { tryRecover(); continue; }

                for (ConsumerRecord<byte[], byte[]> rec : batch) {
                    RecordContext ctx = RecordContext.of(rec, table);
                    switch (pipeline.apply(rec.value(), ctx)) {
                        case StageResult.Ok<LakeRow> ok -> sink.write(ok.value(), ctx);
                        case StageResult.Rejected<LakeRow> r -> {
                            quarantine.send(rec, r.code(), r.detail());   // async; flushed before the report is sent
                            sink.skip(ctx);                               // advances the offset range without a row
                        }
                    }
                }
                if (!Instant.now().isBefore(nextCommit)) {
                    quarantine.flush();                                   // rejected records are durable first
                    control.send(sink.prepareCommit(table));              // phase one: report files + ranges
                    nextCommit = Instant.now().plus(commitInterval);
                }
            } catch (IOException | UncheckedIOException storageFailure) {
                enterDegraded(storageFailure);
            }
        }
    }

    /** Storage is down: stop fetching, keep heartbeating, throw away anything unreported. */
    private void enterDegraded(Exception cause) {
        log.warn("storage unavailable, pausing {}", table, cause);
        sink.abort();
        consumer.pause(consumer.assignment());
        degraded = true;
    }

    private void tryRecover() {
        if (!sink.storageHealthy()) return;                               // cheap probe with a short timeout
        seekToTableOffsets(consumer.assignment());
        consumer.resume(consumer.assignment());
        degraded = false;
    }

    private void rewind() { sink.abort(); seekToTableOffsets(consumer.assignment()); }

    @Override public void onPartitionsAssigned(Collection<TopicPartition> parts) { seekToTableOffsets(parts); }

    /** Unreported work is abandoned: the table still says the old offsets, so the new owner redoes it. */
    @Override public void onPartitionsRevoked(Collection<TopicPartition> parts) { rewindRemaining(parts); }

    private void seekToTableOffsets(Collection<TopicPartition> parts) {
        Map<TopicPartition, Long> committed = tableOffsets.read(table, parts);   // snapshot summary, then fallbacks
        parts.forEach(tp -> consumer.seek(tp, committed.get(tp)));
    }

    private void rewindRemaining(Collection<TopicPartition> revoked) {
        sink.abort();
        Set<TopicPartition> kept = new HashSet<>(consumer.assignment());
        kept.removeAll(revoked);
        seekToTableOffsets(kept);
    }
}
```

`TableOffsets.read` falls back in this order: latest snapshot in the current ancestry that carries `ingest.offsets`; then the Kafka group offset (written only after a table commit, so never ahead of the table); then fail and page. It never falls back to "latest".

### 4.2 Commit coordinator: validate contiguity, one commit per table, offsets in the summary

```java
public final class TableCommitter {
    private final Table table;                                   // org.apache.iceberg.Table
    private final ObjectMapper json;
    private final LongSupplier epoch;                            // bumped each time this instance becomes coordinator
    private final BooleanSupplier stillCoordinator;              // do we still own the control partition?

    /** Called once per commit interval with every report received for this table, in arrival order. */
    public List<Result> commit(List<WorkerReport> reports) {
        table.refresh();
        Map<TopicPartition, Long> expected = new HashMap<>(readOffsets(table));   // from the snapshot summary
        List<WorkerReport> accepted = new ArrayList<>();
        List<Result> results = new ArrayList<>();

        for (WorkerReport r : reports) {
            if (r.ranges().stream().allMatch(x -> x.end() <= expected.getOrDefault(x.tp(), -1L))) {
                results.add(Result.alreadyCommitted(r));         // redelivered report: ignore, do not rewind
            } else if (r.ranges().stream().allMatch(x -> x.start() == expected.getOrDefault(x.tp(), x.start()))) {
                r.ranges().forEach(x -> expected.put(x.tp(), x.end()));
                accepted.add(r);                                 // contiguous: accept as a whole
            } else {
                results.add(Result.rewind(r, expected));         // gap or overlap: reject as a whole
            }
        }
        if (accepted.isEmpty()) return results;
        if (!stillCoordinator.getAsBoolean()) throw new FencedCoordinatorException();

        AppendFiles append = table.newAppend();
        for (WorkerReport r : accepted) {
            for (FileMeta f : r.files()) {
                append.appendFile(DataFiles.builder(table.spec())
                        .withPath(f.path())
                        .withFormat(FileFormat.PARQUET)
                        .withPartitionPath(f.partitionPath())
                        .withFileSizeInBytes(f.sizeBytes())
                        .withRecordCount(f.recordCount())
                        .build());                               // production: also carry column metrics for pruning
            }
        }
        append.set("ingest.offsets", writeJson(expected));
        append.set("ingest.coordinator-epoch", Long.toString(epoch.getAsLong()));
        append.commit();                                         // atomic: files visible and offsets advanced together

        accepted.forEach(r -> results.add(Result.committed(r, table.currentSnapshot().snapshotId())));
        return results;
    }

    /** Compaction and expiry snapshots do not carry the property, so walk back through the ancestry. */
    static Map<TopicPartition, Long> readOffsets(Table table) {
        for (Snapshot s = table.currentSnapshot(); s != null;
             s = s.parentId() == null ? null : table.snapshot(s.parentId())) {
            String v = s.summary().get("ingest.offsets");
            if (v != null) return parseJson(v);
        }
        return Map.of();                                         // caller applies the documented fallbacks
    }
}
```

The coordinator is "whichever instance is assigned the single partition of `ingest.control`": Kafka's group protocol performs the leader election. It commits its control-topic offset only after publishing results, so a crash replays reports, which the `alreadyCommitted` branch absorbs.

### 4.3 Consumer and worker configuration

```yaml
ingest:
  commit-interval:
    default: 3m                      # cold tables
    overrides: { page_view: 60s, purchase: 60s, ad_impression: 60s, session: 60s, api_call: 60s }
  sink:
    max-open-writers: 24
    writer-memory-budget-bytes: 2684354560     # 2.5 GB of a 6 GB heap
    late-event-threshold: 24h                  # older than this goes to the late lane (J1)
  quarantine:
    halt-ratio: 0.01                           # stop the table if > 1% of the last 100k records were rejected
  kafka:
    consumer:
      enable.auto.commit: false
      auto.offset.reset: none                  # never jump silently; out-of-range is an incident
      isolation.level: read_committed
      max.poll.records: 5000
      max.poll.interval.ms: 300000
      fetch.min.bytes: 1048576                 # throughput over latency
      fetch.max.wait.ms: 500
      fetch.max.bytes: 52428800
      max.partition.fetch.bytes: 4194304
      partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
      session.timeout.ms: 45000
    control-producer:
      acks: all
      enable.idempotence: true
```

JVM (container limit 10 GB): `-Xmx6g -Xms6g -XX:+UseG1GC -XX:MaxGCPauseMillis=500 -XX:MaxDirectMemorySize=1g -XX:NativeMemoryTracking=summary -Xlog:gc*:file=/var/log/gc.log:time,uptime:filecount=5,filesize=50m`, with `MALLOC_ARENA_MAX=2` in the environment.

### 4.4 Maintenance jobs (Spark SQL procedures)

```sql
-- Hourly, on partitions that are no longer receiving on-time data
CALL lake.system.rewrite_data_files(
    table    => 'events.page_view',
    strategy => 'sort',
    where    => 'event_time < TIMESTAMP ''2026-11-30 16:00:00''',
    options  => map('target-file-size-bytes', '536870912',
                    'min-input-files', '5',
                    'partial-progress.enabled', 'true'));

-- Daily
CALL lake.system.expire_snapshots(table => 'events.page_view',
                                  older_than => TIMESTAMP '2026-11-27 00:00:00', retain_last => 100);
CALL lake.system.rewrite_manifests('events.page_view');
CALL lake.system.remove_orphan_files(table => 'events.page_view',
                                     older_than => TIMESTAMP '2026-11-27 00:00:00');   -- older than any in-flight write
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Build versus adopt

| Option | Strengths | Weaknesses for this workload |
|---|---|---|
| Kafka Connect + Iceberg sink | Purpose-built; scales by tasks; central commit coordination built in; little code to own | Transform logic limited to single-message transforms; tuning memory per task is coarse |
| Flink + Iceberg sink | Checkpoint-aligned two-phase commit; rich transforms; event-time handling; backpressure built in | A cluster and state backend to operate; checkpoint interval is the freshness floor |
| Spark Structured Streaming | Familiar where Spark already runs compaction; micro-batch commits map naturally to snapshots | Micro-batch latency; a driver per stream is heavy across 200 tables |
| NiFi | Flow management, provenance, many connectors | Record-at-a-time flow-file overhead at 1.5 GB/s; exactly-once into a table format is not its strength |
| Purpose-built workers | Full control of memory, isolation and per-table policy | You own the correctness of the commit protocol forever |

**Production answer: adopt Flink or Kafka Connect with the Iceberg sink** unless a specific requirement rules them out. A purpose-built fleet is defensible only with a concrete reason (per-table isolation and policy beyond what the frameworks expose, or an existing platform to extend). Saying this out loud is part of the Staff signal.

**What every option must implement:** the visible table state and the consumed source position must advance **atomically**, and recovery must resume from the position recorded with the last successful table commit. Flink does it by committing files at checkpoint completion and recording the checkpoint id in the snapshot; the Connect sink does it with a coordinator and a control topic; this guide's design does it with the contiguity rule. The names differ, the mechanism is the same two-phase shape: prepare (durable but invisible files), then one atomic commit.

#### A2. Table partitioning

| Scheme | Pruning for "last 7 days of events" | Late data | File count | Reprocessing |
|---|---|---|---|---|
| Event-time hour | Excellent | Each late event opens an old partition; many open writers and tiny files in old hours | Highest: 24 partitions a day | By source offsets (K7), not by partition |
| Event-time day | Good; coarser | Late data lands in a few day partitions | 24x fewer partitions | Same |
| Ingestion time | Poor: queries filter on event time, so they must scan extra partitions "to be safe" | No late-data problem at all | Lowest | Trivial: partitions equal ingestion windows |

**Choice:** event time, because that is how the data is queried and it is a stated requirement. **Hour** for the 5 hot tables (about 1 TB of Parquet a day each; a day partition would be too coarse to prune), **day** for the 195 cold tables (their hourly partitions would hold a few megabytes each, which is the small-files problem by design). Iceberg's hidden partitioning (`hours(event_time)`) means queries filter on `event_time` and never name a partition column, and the spec can be changed later without rewriting old data.

Late data is handled as an explicit lane, not left to chance (J1). Reprocessing uses the lineage columns, so partitioning by ingestion time is not needed for it.

#### A3. Topic and partition layout under skew

- **Partition count for a hot topic.** The top 5 carry 60% of a 1.5 GB/s peak: 900 MB/s, about 180 MB/s each. At a planning figure of 15 MB/s per core for decode plus Parquet encode (an assumption to measure, not a constant), a topic needs 12 cores at peak. Partitions are the unit of consumer parallelism, so provision for growth and for catch-up at several times real time: **64 partitions**, about 2.8 MB/s each at peak.
- **Key.** Lake ingestion needs no per-key ordering: rows are appended to an unordered table and carry `event_time`. So lake-bound topics should be produced with **no key**, letting the producer's sticky partitioner spread batches evenly. Keying by `tenant_id` with one tenant at 30% puts 30% of the topic on one partition: one consumer thread saturates while 63 idle, lag grows on that partition only, and adding workers does nothing. (Hot-key mechanics: topics 03 and 07.)
- **If the producer cannot drop the key** (another consumer needs per-tenant order), the fix is theirs or yours: they publish to a second unkeyed topic, or you re-shard in the worker by handing decoded batches from the hot partition to a small pool of writer threads. That works here precisely because order does not matter; offsets are still tracked per source partition.
- **Skew across topics** matters for assignment: a worker that happens to own three hot partitions does far more work than one owning three cold ones. Assign hot topics to a dedicated worker pool (separate consumer group and deployment) so capacity and commit interval can be set per class.

#### A4. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Ingest workers | None individually; partitions move, unreported work is redone | Stateless; table offsets are the truth |
| Commit coordinator | Files pile up as reports; **freshness stops for every table**; no data at risk | Standby instances in the same consumer group; takeover is a rebalance (seconds). Shard coordinators by table hash if one is not enough. Alert on age of the last snapshot per table |
| Catalog (Hive Metastore and its relational database) | No commits and no query planning | HA metastore instances; replicated database with automated failover; workers keep writing files and reporting, so the backlog is in the control topic, not in memory |
| HDFS NameNode / object store endpoint | Writers fail; workers enter the degraded state (A7) | NameNode HA with automatic failover; storage calls with timeouts; Kafka retention is the buffer |
| Schema registry | New schema ids cannot be resolved; **known ids keep working** if cached | Cache schemas by id in each worker (ids are immutable, so the cache never needs invalidation) and persist the cache; registry replicas. An unknown id during an outage means pause that table, not quarantine |
| Kafka | No input | RF=3, `min.insync.replicas=2`; nothing in this service can compensate |
| Control topic | Reports cannot be sent | Same cluster as the data; if it is down, so is the source |
| Maintenance jobs | Nothing immediate; file and metadata counts creep until planning slows | Alert on files per partition and manifest count, not on job success alone |

The component people forget is the coordinator: introducing it trades a contention problem for a freshness single point. It holds no state that is not in the control topic or the table, which is what makes its failover cheap.

#### A5. Freshness versus efficiency

| Commit interval | Freshness | Files and snapshots | Catalog load | Memory |
|---|---|---|---|---|
| 10 s | About 15 s | 6x the files of 60 s, each tiny; 8,640 snapshots per table per day | High; commits may queue | Low: writers never fill |
| 60 s | About 70–90 s | Hot table: each worker's file per partition per minute is tens of megabytes; 1,440 snapshots a day | Comfortable | Moderate |
| 15 min | Up to 16 min: breaks a 5-minute SLO | Files near the target size without compaction | Trivial | Highest: writers hold up to a row group each for a long time |

The interval trades latency for throughput in the classic way, with an extra term: file count. **Set it per table.** Hot tables: 60 s, comfortably inside 5 minutes with room for a coordinator failover. Cold tables: 5 minutes is too slow for the SLO if the commit itself takes time, so use about 3–4 minutes, or relax their SLO explicitly: a table receiving 20 events a second does not need 60-second commits producing 1,440 files of a few hundred kilobytes each day. Compaction is the second half of the answer: it lets ingestion optimise for freshness while the table converges on large files an hour later.

#### A6. Reader isolation

- **(a) Directory-of-files table.** The reader lists partition directories and reads whatever files exist at that moment. During a commit it can see some of a batch's files and not others; during a compaction it can see both the small inputs and the compacted output (double counting), or neither if the inputs were deleted before the output was renamed in. Two queries a second apart can disagree in ways that are not "one is newer".
- **(b) Snapshot-based table.** The reader resolves the table's current metadata pointer once and plans against that snapshot. Commits and compactions create new snapshots; the reader's files are immutable and are not deleted until snapshot expiry, which runs days later. Every query sees a state that corresponds to a whole number of commits.

For finance this is the difference between a reconcilable and an unreconcilable system. A row count taken from a snapshot corresponds to a known set of source offsets (they are in the snapshot summary), so "table rows equal produced records minus quarantined records up to offset X" is a checkable statement.

#### A7. [Staff] Four-hour storage outage

- **During the outage.** The first failed flush puts each task in the degraded state: it aborts open writers, pauses its partitions and keeps polling so that it stays in the group (no rebalance churn). Nothing is buffered in memory. The coordinator has nothing to commit. Kafka keeps accepting producer traffic. Alerts fire on freshness, not on consumer death.
- **Backlog.** 4 h x 500 MB/s average = 7.2 TB (more if the outage spans the daily peak). Kafka retention is 72 hours, so headroom is ample; confirm broker disk has room for normal retention, which it must anyway.
- **Catch-up time.** Capacity is sized at 40 pods x 4 cores x 15 MB/s = 2.4 GB/s. With 500 MB/s still arriving, the surplus is about 1.9 GB/s: 7.2 TB / 1.9 GB/s is roughly 63 minutes. If the pods only matched the 1.5 GB/s peak, the surplus would be 1.0 GB/s and catch-up would take 2 hours. Catch-up speed is a capacity decision made in advance.
- **File sizes.** Better than normal: writers fill to the target size within a commit interval, so backlog data lands in near-ideal files.
- **Memory.** Worse than normal: the backlog spans four hours of event time, so each task has more partitions open at once, all filling quickly. The writer cap and the byte budget (J1) are what keep catch-up from becoming an OOM loop. Fetch sizes do not grow, because they are bounded by configuration.
- **Downstream.** The storage and catalog see a burst of large writes and commits; the first compaction after recovery has little to do.
- **What turns it into data loss:** an outage approaching retention (72 h) with nobody extending `retention.ms`; `auto.offset.reset=latest` silently skipping the backlog; workers that buffered in memory or local disk and were then restarted; a coordinator that, on recovery, falls back to "latest" because old snapshots had been expired. The design answers each: retention-headroom alert, `none`, no local buffering, documented fallback order.

### Java, Spring Boot, and concurrency

#### J1. OOM under late-data skew

**Why late data kills the worker.** A columnar writer buffers rows in memory until it has a full row group (128 MB here), because it must write each column's values contiguously. Memory use is therefore proportional to the **number of open writers**, not to throughput.

- Normal: 6 open writers, each somewhere between empty and one row group: at most 6 x 128 MB = 768 MB, typically half that.
- Incident: events span 7 days = 168 hourly partitions per table. With 3 tables on the worker, up to 504 writers open. They fill slowly (each receives a trickle), so none reaches the row-group size and flushes. At only 12 MB buffered each, that is 6 GB: the whole heap.

**Why the restart loop makes no progress.** The worker died before reporting, so the table's offsets did not move. It restarts, seeks to the same offsets, reads the same records, opens the same 504 writers and dies at the same place. The batch is a poison pill by memory rather than by content.

**Fixes:**

| Fix | Effect | Cost |
|---|---|---|
| **Cap open writers** (LRU eviction, 24 here) and a **byte budget** that rolls the largest writers when exceeded | Memory is bounded regardless of data shape; the loop is broken because progress is made in small flushes | Evicted partitions get several small files; compaction must clean old partitions too |
| **Late lane**: events older than a threshold (24 h) are routed to a separate topic and worker pool whose table writes use day-level clustering and a longer commit interval, or are written to a staging table and merged hourly | Hot path memory is unaffected by client behaviour | A second path to operate; late rows appear minutes later than on-time rows |
| **Clustered writing**: sort each poll batch by partition and write one partition at a time | One open writer at a time | A file per partition per batch: maximum small files; only reasonable for the late lane |
| Smaller row groups for trickle partitions | Less buffered per writer | More row groups per file; slightly worse scan efficiency |

Raising the heap is not on the list: the next SDK release uploads 30 days. Also bound the damage at the edge: have the SDK cap how old an event it will upload, and treat events with an `event_time` in the future or older than a policy limit as rejects.

#### J2. Backpressure when the sink is slow

**Threading model.** One thread per task does poll, pipeline and write. This is deliberate: when writing is slow, the thread is not polling, so the consumer fetches nothing more, and backpressure reaches Kafka with no queue to size. A pod runs several tasks, one per core, each with its own consumer. Queues between a poll thread and writer threads buy parallelism but need an explicit bound and `pause()`/`resume()`; add them only for the single-hot-partition case in A3.

**Group membership.** If a storage call blocks the thread beyond `max.poll.interval.ms`, the client leaves the group and a rebalance follows; the new owner hits the same slow storage, and so on (the loop from topic 01 K6, with storage in place of the payment call). Prevent it structurally:
- Every storage call has a timeout well under `max.poll.interval.ms`.
- A failed or timed-out flush moves the task into the **degraded** state: abort writers, `pause()` all partitions, keep calling `poll()`, probe storage, and on recovery seek to the table's offsets and resume (section 4.1). Membership is preserved and no work is half-done.
- `max.poll.records` bounds how much work one loop iteration can represent.

**Memory before your code runs.** Fetched but not yet returned records live in the consumer's buffers. Bounds: `max.partition.fetch.bytes` per partition per fetch and `fetch.max.bytes` per fetch request. For 50 partitions at 4 MB the per-partition bound sums to 200 MB, but a single fetch response is capped by `fetch.max.bytes` (50 MB), and fetches go to several brokers concurrently, so plan for a low multiple of 50 MB of compressed data. Compressed batches expand on decompression (lz4 at 2–4x), and decoded objects are larger again, which is why `max.poll.records` matters: it limits how many are materialised at once. Paused partitions keep whatever was already fetched for them in the buffer until resumed.

#### J3. Heap sizing and collector choice

**Allocation rate.** 60 MB/s of Avro bytes become, per record, a decoded object graph (boxed fields, strings, maps) of several times the wire size, then column buffers. A working estimate is 5–10x: **300–600 MB/s** of allocation, nearly all of it dead within one poll iteration. That is a young-generation workload: frequent, cheap young collections, and very little promotion if writers' buffers are the only long-lived data.

**Heap budget (6 GB):**

| Component | Budget |
|---|---|
| Open writer buffers (enforced by the byte budget) | 2.5 GB |
| One poll batch decoded (5,000 records and their rows) | about 0.3 GB |
| Consumer fetch buffers and decompression | about 0.3 GB |
| Schema cache, table metadata, producer buffers, framework | about 0.4 GB |
| Headroom so the collector is not working at the edge (about 40%) | about 2.5 GB |

The only component that grows with data shape is the first, which is why it is the one with an enforced limit.

**Collector.** There is no pause SLA: nothing user-facing waits on this JVM, and the only pause-sensitive mechanism is the group session timeout (45 s). So optimise for throughput: G1 with a relaxed pause target (or the parallel collector) is right. ZGC would cut pauses nobody is waiting on, in exchange for more CPU and memory overhead. The authorization switch in topic 08 has the opposite profile (a 100 ms budget, small heap of live state) and the opposite answer. What to watch here: old-generation occupancy trending up (a writer or cache leak), humongous allocations from very large records or buffers (mechanics in topic 01 J7), and time in GC above a few percent.

**Cutting allocation:**
1. Decode Avro with object reuse (`reader.read(reuse, decoder)`) or decode straight into the writer's row representation instead of building a generic record and then copying it.
2. Avoid per-record intermediate strings and maps in transforms: operate on the decoded fields, pre-resolve field positions per schema id once, and cache partition-key computation per distinct hour.

#### J4. Killed with a healthy heap

Exit code 137 with no `OutOfMemoryError` means the **kernel** killed the process for exceeding the container limit. The heap is only part of the process's memory.

**Where the other 2 GB goes in this JVM:**
- Compression codecs (zstd, snappy, lz4) are native libraries that allocate working buffers outside the heap, per open writer and per decompressing fetch.
- Direct byte buffers: the Kafka client's network layer, TLS, and storage client libraries. The default cap on direct memory is roughly the heap size, so "unbounded for practical purposes".
- Thread stacks (about 1 MB each by default), metaspace, the JIT code cache, GC structures (G1's remembered sets scale with heap size).
- The native allocator itself: glibc creates many per-thread arenas and returns freed memory to the OS reluctantly, so resident memory ratchets up under bursty native allocation.

**Measuring.** Compare three numbers: container RSS, heap committed, and the JVM's native memory tracking total (`-XX:NativeMemoryTracking=summary`, then `jcmd <pid> VM.native_memory summary`). Native memory tracking accounts for what the JVM itself allocates (heap, metaspace, threads, code cache, GC, and direct buffers in recent JDKs). It does **not** see allocations made by native libraries through `malloc`, such as a codec's internal buffers. A gap between RSS and the tracked total is therefore native-library or allocator memory; `pmap` or allocator profiling narrows it further. (Direct-buffer leak hunting is covered in topic 08.)

**Changes:**
- Size the heap at 60–65% of the limit for this kind of JVM, not 75%, or raise the limit: here, 6 GB heap in a 10 GB container.
- Cap direct memory with `-XX:MaxDirectMemorySize` so excess fails as a Java error with a stack trace instead of a kernel kill.
- Set `MALLOC_ARENA_MAX` to a small number, or use an allocator such as jemalloc, to stop arena growth.
- Bound open writers (J1): native codec memory scales with them too.
- Alert on container working-set against the limit, not only on heap.

#### J5. Pattern selection

**Pipeline.** A stage is a function from input to either a value or a typed rejection (`StageResult` in section 2). The contract:
- Stages are stateless or hold only caches; they are composed once per table.
- Bad data is a **return value**, never an exception. Exceptions are reserved for infrastructure failures (storage, registry unreachable), which must stop or pause the task rather than quarantine a record. Conflating the two is how a registry outage quarantines a million good records.
- Each stage is independently testable with a table of inputs, and the rejection carries a reason code that lands in the quarantine table.
- Order encodes dependencies: decode before reconcile before validate before transform before partition.

**Template Method for sinks.** The base class fixes the lifecycle: `write` (find or open writer, append, advance offset range, enforce size and memory limits), `prepareCommit` (close **all** writers, then snapshot the offset ranges and file list together), `abort` (drop everything unreported). Subclasses supply only `openWriter`, `closeWriter`, `abortQuietly` and the target size.

The fixed skeleton is a correctness matter: the exactly-once argument depends on the report's offset ranges describing exactly the rows in exactly the reported files. If each sink implemented its own flush ordering, one of them would eventually snapshot ranges before closing a writer and report offsets whose rows were still in memory. Making those methods `final` in the base class means the invariant is proved once.

**Strategy instead.** Prefer composition when the variation is orthogonal to the lifecycle or when there are several independent axes: file format (Parquet or Avro), compression, file naming, the rolling policy. Those are injected collaborators; trying to express them by inheritance multiplies subclasses (sinks x formats x policies). Rule of thumb: Template Method when subclasses must not be able to reorder the steps; Strategy when the caller should be able to mix and match parts. The design uses both: a template for the commit lifecycle, strategies inside it.

#### J6. [Staff] Rebalance and zombie writers

**With "write files, then commit offsets to Kafka".** The zombie wakes, finishes its files, and either moves them into place (plain directory table) or commits them to the table. Its Kafka offset commit then fails because its generation is stale, but the files are already visible. The new owner has meanwhile reprocessed the same offsets and written its own files. **Duplicates**, and nothing in the system can tell which files overlap. Kafka's generation fencing protects the offsets, not the sink.

**In `onPartitionsRevoked`.** Abandon everything unreported: abort open writers and clear the offset ranges. Because resumption is driven by the table's offsets, the new owner will redo that work. Trying to finish and commit inside the callback is slower, delays the rebalance, and is unnecessary. Written-but-unreferenced files are orphans, removed by the scheduled orphan cleanup (which must only delete files older than any plausible in-flight write).

With several source partitions feeding one file, a partial revoke leaves files containing rows from a partition the worker no longer owns. The simple, safe rule is the one in section 4.1: abort all open writers and seek the partitions it still owns back to the table's offsets. Rebalances are rare; a minute of redone work is cheap.

**The check that does not depend on timing.** Every report carries, per source partition, the offset range `[start, end)` covered by its files. The coordinator accepts a report only if each `start` equals the table's current offset for that partition (including ranges accepted earlier in the same commit). Apply it to the zombie:
- The new owner has already had `[100, 180)` committed for partition 12. The zombie's report says `[100, 160)`. Its start (100) is not the table's offset (180): rejected as a whole, and the zombie is told to rewind. Its files are never referenced.
- If the zombie's report arrives first, it is accepted (it is correct data), and the new owner's overlapping report is the one rejected.

Either way each offset is committed exactly once. There are no leases or clocks in the argument, only a compare against state that changes atomically with the data.

### Database, transactions, and Kafka

#### K1. Files and offsets are a dual write

"Flush files, then `commitSync()`":

| Interleaving | Result |
|---|---|
| Files written and visible; crash before the offset commit | **Duplicates**: the restart re-reads and re-writes the same records |
| Files written; rebalance; offset commit rejected (stale generation) | **Duplicates**, as in J6 |
| Some of a batch's files written, then a crash | **Partial visibility** plus duplicates after restart |
| Flush "succeeds" from the client's view but the storage write is not durable (unsynced, then a node loss); offsets committed | **Loss** |
| `commitSync()` times out but actually succeeded; the worker treats it as failed and retries the batch | **Duplicates** |

Reversing the order (commit offsets, then write) turns the first row into **loss**, which is worse. There is no ordering of two independent commits that is atomic; this is the same structure as topic 01 K1 with a file system in place of a database.

**Kafka transactions.** They make writes to Kafka topics and consumer-offset commits atomic **with each other**. A Parquet file on HDFS is not a Kafka write, so the file flush cannot join the transaction (what transactions do and do not cover: topic 08). `isolation.level=read_committed` is still correct for the **input** side: if producers use transactions, it prevents ingesting records from aborted transactions. It contributes nothing to the sink's atomicity.

**The two techniques that work:**
1. **Store the offsets atomically with the data**, in the sink's own commit. Here: in the snapshot summary of the same commit that adds the files. Recovery reads offsets from the sink.
2. **Make the write idempotent**: derive file identity deterministically from the source position (for example `<topic>-<partition>-<startOffset>-<endOffset>.parquet`) so that a retry overwrites or is detected rather than adding a second copy. This requires deterministic batch boundaries, which is awkward when flushes are driven by memory pressure; it is the standard approach for plain directory sinks.

The design uses the first, and the contiguity check gives the effect of the second at the report level.

#### K2. Two-phase commit sink

**Why not let every worker commit.** A table-format commit is an optimistic compare-and-swap of the table's metadata pointer. Forty workers committing to one table each minute means 40 commits a minute racing each other: each loser refreshes, rebuilds and retries, so latency and catalog load grow with the square of contention. Each commit also creates a snapshot and at least one manifest: 40 x 1,440 = 57,600 snapshots a day on one table, against 1,440 with a central committer, and correspondingly more metadata for every query to read.

**Phase one (prepare), per worker.** Close all writers. The files are durable in their final location but referenced by nothing, so no reader can see them. Publish a `WorkerReport` (files and offset ranges) to the control topic with `acks=all`. After this, the work is durable in two places: the files, and the description of them.

**Phase two (commit), coordinator.** Read the reports for a table, validate contiguity against the table's offsets, and perform one append that adds every accepted file and writes the new offset map into the snapshot summary. The catalog's atomic pointer swap is the commit point. Publish results; workers then advance Kafka's group offsets for monitoring.

**Failure walk-through:**
- *Worker crashes after writing files, before reporting.* The table's offsets did not move. The restarted worker (or the new owner) seeks to them and rewrites. The unreported files are orphans.
- *Worker crashes after reporting.* The report is self-sufficient; the coordinator commits it. The new owner seeks to the table's offsets; if it starts before the report is committed, its first report overlaps and is rewound once. Correct, slightly wasteful.
- *Coordinator crashes after the table commit, before committing its control-topic position.* On restart it re-reads the same reports. Every range now ends at or below the table's offsets, so they are recognised as already committed and acknowledged without a rewind.
- *A report is delivered twice.* Same branch: already committed.
- *Coordinator crashes before the table commit.* Nothing happened; the replacement processes the reports.
- *The commit call times out with an unknown outcome.* Refresh the table and read the offsets: they reveal whether the commit landed. Never re-append blindly.

**[Staff] Two coordinators at once.** Leadership comes from owning the single control partition, so a paused coordinator can wake after a successor has started. Protections, in order:
1. Both validate against the table's offsets after a refresh. The stale one will usually find its reports already committed.
2. It checks that it still owns the control partition immediately before committing.
3. The coordinator epoch is written into every snapshot summary, making an overlap detectable afterwards.

The residual risk is a narrow race: both validate against the same base, one commits, and the other's append, rather than failing, is transparently retried by the table library on top of the new base (appends do not logically conflict), re-adding files for offsets already committed. Honest mitigations rather than a claim of impossibility: keep the window small (ownership check right before commit; commit timeout shorter than the session timeout); make the coordinator's commit fail rather than auto-retry on a concurrent change, then re-validate (this may mean separating the coordinator's retry behaviour from that of compaction jobs, which do want retries, and is library- and version-dependent); and run a continuous audit that the lineage columns `(_kafka_partition, _kafka_offset)` are unique per table, which turns any breach into an alert with an exact repair (delete the duplicate file). The existing sinks make the same single-committer assumption.

#### K3. HDFS versus object storage

**Rename-based commit.** On HDFS a rename is a single atomic metadata operation in the NameNode, and a directory rename moves every file under it at once. So "write to `_temporary/attempt-N/`, then rename into the partition directory" exposes a file completely or not at all.

On S3-style object storage there are no directories and no rename. A "rename" is a copy of each object followed by a delete: it takes time proportional to data size, is not atomic for one file, and is certainly not atomic for a set. A crash midway leaves some files in place, and a reader in between sees a partial set. (Listing used to be eventually consistent as well; S3 has been strongly consistent for reads and listings since late 2020, so that particular hazard is gone on S3 itself, though not necessarily on every compatible store.) This is why object-store committers exist that avoid rename by completing multipart uploads at commit time.

**Even on HDFS,** each rename is atomic but twelve renames into twelve partition directories are twelve separate operations. A reader listing between the fourth and fifth sees a third of the batch. A crash there leaves it that way until recovery logic runs.

**Table-format commit.** Data files are written once, directly to their final paths, and never moved. Committing means writing new metadata files (manifests and a new table metadata file) and then swapping **one pointer** from the old metadata file to the new one. That swap is the only step that needs atomicity, and it is the catalog's job: a compare-and-set on the table's metadata location (a locked update in the Hive Metastore, a transactional row update in a JDBC catalog, or the commit endpoint of a REST catalog). Storage only needs to be able to write an object and read it back. This is why the same design runs on HDFS and object storage, and why catalog availability is on the SPOF list.

#### K4. The small-files problem

**Arithmetic for the naive design** (each worker flushes every open partition every minute and commits it):
- 40 workers x about 30 active (table, partition) pairs each x 1,440 minutes = about **1.7 million files a day**.
- 8.6 TB a day / 1.7 million = about **5 MB average**, against a 256–512 MB target. The target would be 8.6 TB / 384 MB, about 22,000 files a day: 80 times fewer.
- Late data multiplies the pairs; cold tables contribute files of a few kilobytes.
- Over a year: more than 600 million files.

**Costs:**
- **NameNode.** Every file, directory and block is an in-memory object of roughly 150 bytes, and the usual sizing rule is about 1 GB of heap per million files. 600 million files a year is hundreds of gigabytes of NameNode heap, with long GC pauses and slow restarts well before that. On object storage the equivalent cost is request count and per-request latency.
- **Query planning.** The planner must read metadata for every candidate file. Millions of entries mean planning in minutes and large planner memory.
- **Table metadata.** One manifest entry per file and at least one manifest per commit; metadata files grow and every commit rewrites more.
- **Read performance.** Each file costs an open, a footer read and a seek. Tiny files have tiny row groups, so compression and column statistics are less effective, and engines schedule a task per file or per split.

**Write-time fixes:**
- One writer per (table, partition) per worker, kept open across polls and closed only on commit, target size or memory pressure.
- Per-table commit interval (A5); day partitions for cold tables (A2).
- Central committer (K2), which also cuts snapshots and manifests.
- Fewer workers per table: a cold table should be consumed by one task, not spread across 40.
- Late lane (J1).

**After the fact: compaction.** A scheduled job rewrites the small files of a partition into target-size files (bin-packing, or sorting to improve statistics) and commits a snapshot that swaps old files for new. Run it on partitions that have stopped receiving on-time data (older than an hour or two), and again later for partitions that received late rows.

**Conflict rules.** Ingestion only **appends** new files; compaction **replaces** existing ones. Those do not conflict: if an append lands while compaction is running, the compaction commit is retried on top of it and still replaces only the files it read. Compaction does conflict with anything that **removes or rewrites the same files**: a reprocessing overwrite (K7), a row-level delete, another compaction. Then one side's commit fails validation and must be retried from the start; enable partial progress so a long compaction commits per file group rather than all-or-nothing, and schedule backfills to pause compaction on the affected table.

**The other maintenance jobs:**

| Job | If skipped |
|---|---|
| Snapshot expiry | Replaced files are never deleted: storage grows without bound and the metadata file lists every snapshot ever made |
| Orphan file removal | Files from aborted writers and failed jobs accumulate invisibly |
| Manifest rewrite | Thousands of small manifests: planning slows even when data files are large |
| Old metadata file cleanup | A metadata file per commit, forever |

Two cautions: expiry must retain enough history that the offset lookup in section 4.2 always finds an ingest snapshot (hence `retain_last` and the fallback order), and orphan removal must use an age threshold longer than any in-flight write or it will delete files that are about to be committed.

#### K5. Schema evolution and poison records

**(a) New optional field.** Fully automatic. The decode stage fetches the new writer schema by id. The reconcile stage sees a field the table lacks and evolves the table: add an optional column. Table formats that track columns by field id make this a metadata-only change; existing files simply read the new column as null. Multiple workers will race to add it: make the evolution idempotent (refresh, check, add, retry on conflict), or delegate it to the coordinator. Safe automatic changes are: add an optional column, widen a type (`int` to `long`, `float` to `double`, larger decimal precision), and relax required to optional.

**(b) `string` to `long`.** Not compatible in either direction: old files cannot be read as `long`, and new values do not fit the old column's meaning. With compatibility enforcement in the registry this change is **rejected at registration time**, before any record is produced, which is the right place to stop it. If it arrives anyway (enforcement off, or a new subject), the reconcile stage rejects those records with `INCOMPATIBLE_TYPE` and they go to quarantine; since every record from that producer version will fail, the halt threshold trips and the table pauses (below). The fix is a decision for people: a new column (`amount_v2`), or a new table version.

**(c) Bytes with no valid schema id.** The decode stage returns `NO_MAGIC_BYTE` or `UNKNOWN_SCHEMA`; the record is quarantined with its original bytes. Distinguish carefully: "the registry says this id does not exist" is a reject; "the registry is unreachable" is an infrastructure failure and must pause the table, not quarantine. (Deserializer-level handling in Spring Kafka, such as `ErrorHandlingDeserializer`, is in topic 04; this design consumes `byte[]` and decodes in the pipeline, so a bad record can never throw out of `poll()`.)

**Compatibility mode.** `FULL_TRANSITIVE` for lake-bound subjects. Lake data is long-lived: files written under every historical schema must stay readable under the current table schema (backward, across all versions, hence transitive), and a reprocess replays old records through new code while old readers may still consume new records (forward). In practice this permits adding and removing **optional fields with defaults** and nothing else. The registry default (`BACKWARD`, against the previous version only) is too weak for data kept five years. This is a governance rule to agree with producer teams, and the one place where saying no early is far cheaper than fixing later.

**Quarantine path.** Rejected records are produced to a dead-letter topic and landed in `lake.ops.quarantine` with: source topic, partition, offset, Kafka timestamp, schema id if known, reason code and detail, and the **original bytes**. The source offset still advances (the range in the worker report covers it), so ingestion is never blocked; the lake has no ordering to preserve, which makes this simpler than the cases in topic 04. Row-count reconciliation becomes `table rows + quarantined rows = offsets consumed`. Getting records back: once the cause is fixed (schema registered, column added), the replay endpoint re-injects the selected quarantine rows through the pipeline as a small backfill; their lineage columns keep the original partition and offset, so replaying twice is detectable.

**When to stop instead.** A quarantine is for bad **records**; a high reject rate signals a bad **deploy**, and dumping a whole topic into quarantine converts a five-minute rollback into a multi-day replay. Halt the table (pause its partitions, page the owning team) when rejects exceed a threshold such as 1% of the last 100,000 records, or when one reason code affects every record from a schema id. Kafka retains the data while people decide. Other tables are unaffected because topics, tasks and commits are per table.

#### K6. Consumer lag

**How fast the SLO is breached.** Suppose the topic normally runs at 150 MB/s, with workers provisioned for 300 MB/s, and the rate triples to 450 MB/s. The shortfall is 150 MB/s, so for every second of wall time, a third of a second of data is left behind: lag in time grows at (450 - 300) / 450 = 0.33 seconds per second. Freshness normally sits near 90 seconds, so the 5-minute limit is reached after about (300 - 90) / 0.33, roughly **10–11 minutes**. Over the two hours, the backlog reaches 150 MB/s x 7,200 s = about 1.1 TB, or 40 minutes of data. Afterwards, with the rate back at 150 MB/s and 150 MB/s of surplus, draining takes another two hours unless capacity is added.

**Limits on scaling out.**
- Consumers per topic cannot exceed its partitions (64): one more reason to over-provision partitions.
- Adding tasks triggers a rebalance; with cooperative assignment only moved partitions pause, but each moved partition's unreported work is redone (mechanics in topics 01 and 07). Scale in one step, not ten.
- New JVMs are slow until warmed up.
- The downstream must absorb it: storage write throughput and catalog commit rate.
- Skew: if the surge is on a few partitions (a hot key), more consumers do not help (A3).

Catch-up has one helpful property: files get larger and commits fewer per byte, so the sink side becomes more efficient exactly when it is busiest.

**Sixty hours of lag, 72 hours of retention.** In order:
1. **Buy time:** raise `retention.ms` on that topic now (it is a dynamic topic config) after checking broker disk headroom. This is the only step that prevents loss; do it first.
2. **Protect against the silent version of loss:** confirm `auto.offset.reset=none` so that an out-of-range position raises an error instead of jumping forward.
3. **Add capacity** up to the partition count for that topic, taking it from cold tables if necessary.
4. **Cheapen the work:** switch the topic to the raw-archive sink (original bytes into large files, no decode or columnar encoding), which runs several times faster. The data is then safe in the lake and can be converted to Parquet without a deadline.
5. Only as an explicit business decision, skip ahead on low-value topics, recording the skipped offset ranges so they can be backfilled from the archive.

And fix the monitoring that let lag reach 60 hours: alert on **lag in time divided by retention**, at 25% and 50%, per topic.

**Zero progress, growing end offset, no errors.** With `read_committed`, a consumer can read only up to the **last stable offset**: the offset of the earliest still-open transaction in the partition. If a transactional producer has hung with a transaction open, everything after it (including other producers' committed data) is invisible, and `poll()` returns nothing while the log end offset keeps advancing. It resolves when the transaction commits or aborts, or when the broker aborts it after the producer's `transaction.timeout.ms`. Diagnose by comparing the partition's last stable offset with its end offset; prevent with a short transaction timeout on producers to lake-bound topics. (Transaction internals: topic 08.)

#### K7. [Staff] Reprocessing and backfill

**Why "delete the partitions and replay" is wrong.**
- The bug window is in **ingestion time** (02:00–08:00); table partitions are by **event time**. The affected rows are spread over many event-time partitions (late data), and each of those partitions also contains rows ingested outside the window that are correct. Dropping partitions deletes good rows; replaying only the window does not restore them.
- Between the delete and the end of the replay, readers see missing data. Finance runs at 11:05.
- A replay that fails halfway leaves a table that is neither old nor new.

**Design.**
1. **Identify the affected rows by source position.** Translate the ingestion-time window into per-partition Kafka offset ranges (from the snapshot summaries at the window's edges, or `offsetsForTimes` as an approximation). The lineage columns `_kafka_partition` and `_kafka_offset` (and `_pipeline_version`) identify exactly the rows to replace, whatever event-time partition they are in.
2. **Replay into staging.** A separate consumer group reads those offset ranges (Kafka still has them: the window is at most 9 hours old against 72 hours of retention) through the corrected pipeline, writing new data files that are not yet referenced by the table.
3. **Swap atomically.** One table commit removes the affected rows and adds the corrected files. With a copy-on-write overwrite: rewrite the data files that contain affected rows, keeping their unaffected rows and substituting corrected ones, and commit an overwrite that replaces old files with new. With row-level deletes: commit a single snapshot containing delete files matching the offset ranges plus the new data files. Either way readers see the old rows until that snapshot and the corrected rows from it, with no gap or overlap. Commit with conflict validation from the snapshot the job started at, so that a concurrent change to those files fails the commit instead of corrupting it.
4. **Verify before and after:** row count of corrected rows equals the count removed (plus or minus quarantine changes); lineage uniqueness holds. The pre-swap snapshot id is recorded so that a rollback is one metadata operation, within the snapshot retention period.

**Not starving live ingestion.** The backfill is a bulkhead: its own consumer group, its own worker pool and memory, a byte-rate limit, and its own commits through the coordinator's per-table queue so it never holds up the minute-by-minute appends. Live appends do not conflict with the overwrite (they add new files; the backfill replaces specific old ones). **Compaction does conflict**: if compaction rewrites a file the backfill intends to replace, whichever commits second fails validation. Pause compaction for that table (or restrict its `where` clause away from affected partitions) for the duration, and expect to retry the final swap if anything slipped through.

**Discovered 10 days later.** Kafka no longer has the records. What must already exist:
- A **raw archive**: every record's original bytes, with topic, partition, offset and timestamp, written to cheap storage by the `RawArchiveSink` (the "bronze" layer). It is the replay source beyond retention, and it is the cheap-ingest fallback in K6. Its cost is about one extra copy of the compressed input, with lifecycle rules for expiry.
- The **lineage columns**, so the affected rows can still be identified.
- `_pipeline_version` on every row and a record of which version was deployed when, so "which rows were produced by the buggy code" is a query rather than an investigation.
- Deterministic, versioned transforms: reprocessing must not depend on lookups whose values have since changed (for a currency conversion, the rate must be resolved by event time from a versioned rate table, not "current rate").
- Snapshot retention long enough to cover the usual discovery delay for cheap rollback, and an understanding that beyond it the reprocess is the only path.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Duplicate rows after a worker restart or rebalance | Files and Kafka offsets committed separately | Store offsets in the table commit; resume from the table |
| Zombie worker's files appear after it lost its partitions | Kafka fences offsets, not the sink | Contiguity check on reported offset ranges; reject and rewind |
| Thousands of snapshots, commit retries, slow catalog | Every worker commits to the table | Central coordinator: one commit per table per interval |
| Readers see partial batches or double counts during compaction | Directory-of-files table; renames are not atomic as a set (or at all on object storage) | Snapshot-based table format; atomic pointer swap in the catalog |
| OOM loop that restarts at the same offset | Memory proportional to open writers; late data opens hundreds | Cap open writers, byte budget, late lane |
| `OOMKilled` with heap at 60% | Native memory: codecs, direct buffers, allocator arenas | Heap at 60–65% of the limit, cap direct memory, limit arenas, measure RSS against tracked memory |
| Rebalances whenever storage is slow | Poll thread blocked in a storage call | Timeouts; degraded state with pause and continued polling |
| Planning takes minutes; NameNode heap alarms | Millions of small files and manifests | Per-table commit interval, coarser partitions for cold tables, compaction, expiry, manifest rewrite |
| A producer deploy floods the quarantine | Treating a bad deploy as bad records | Compatibility enforced in the registry; halt the table above a reject ratio |
| Registry outage quarantines good records | Infrastructure failure handled as a data error | Cache schemas by id; pause on unreachable, reject only on "does not exist" |
| Lag grows on one partition only | Keyed producer with a hot key | No key for lake-bound topics; re-shard in the worker |
| Consumer idle while the end offset grows | Open transaction pins the last stable offset under `read_committed` | Short producer transaction timeout; monitor last stable offset |
| Lag approaching retention | No alert on lag relative to retention | Extend retention first, add capacity, raw-archive mode |
| Reprocess leaves missing or doubled rows | Deleting by partition and replaying non-atomically | Identify rows by source offsets; replay to staging; one atomic overwrite |
