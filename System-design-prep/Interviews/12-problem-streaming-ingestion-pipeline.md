# 12 — Problem: Streaming Ingestion into a Data Lake (Cloudera)

**Self-test sheet. No answers here.** Reference guide: `12-solution-streaming-ingestion-pipeline.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** exactly-once sink commits (files and offsets are two systems), heap OOM and backpressure under skewed and late data, the small-files problem, schema evolution and poison records with lag and reprocessing.
**Patterns under test:** Pipeline, Template Method (sinks).
**Owned elsewhere, cross-referenced only:** rebalance-storm mechanics (01), poison-pill handling in Spring Kafka (04), hot partition keys (03, 07), Kafka transactions and exactly-once internals (08).

---

## 1. Business and scale context

### Problem statement

You own the **Lake Ingest Service** of a data platform: it continuously moves events from Kafka into analytical tables in the data lake (Parquet files on HDFS or object storage, registered in a table catalog) so that SQL engines such as Impala, Spark and Trino can query them within minutes. Producers are hundreds of application teams publishing Avro events through a schema registry. Your consumers are analysts, finance (billing is computed from these tables) and ML pipelines.

Each event type has its own Kafka topic and its own lake table. Events carry an `event_time` set by the producing device or service; mobile clients buffer offline and can upload events days late.

```
Producers -> Kafka (one topic per event type) -> Lake Ingest Service -> Parquet files + table catalog -> SQL engines
```

### Scale

| Metric | Value |
|---|---|
| Event types (topics, tables) | 200; the top 5 carry 60% of volume |
| Events per second | average 500,000; peak 1,500,000 |
| Average event size (Avro, uncompressed) | 1 KB |
| Raw throughput | average 500 MB/s; peak 1.5 GB/s |
| Events per day | 500,000 x 86,400 = 43.2 billion |
| Raw volume per day | 43.2 billion x 1 KB = about 43 TB |
| Lake volume per day (Parquet + zstd, about 5x) | about 8.6 TB |
| Lake volume, 5 years | 8.6 TB x 365 x 5 = about 15.7 PB before replication or erasure coding |
| Kafka partitions | about 600 in total; hot topics 64 each |
| Kafka retention | 72 hours |
| Late events | 3% arrive more than 1 hour late; a long tail up to 7 days |

### Functional requirements

1. Every event in Kafka lands in its table **exactly once**: finance reconciles row counts against producer counts.
2. Tables are partitioned by **event time** so that queries prune by date and hour.
3. Producers may evolve schemas (add fields, and occasionally worse) without coordinating a deploy with you.
4. Malformed records must not stop ingestion and must not be silently dropped.
5. Operators can **reprocess** a time range (for example after a transformation bug) without duplicating or losing rows.

### Non-functional requirements

1. Freshness: an event is queryable within 5 minutes of reaching Kafka, p99.
2. Readers never see partial files or half-committed batches.
3. Files average 256–512 MB after maintenance; table metadata stays small enough that query planning takes seconds.
4. Ingestion survives a 4-hour outage of the lake storage or catalog without data loss.
5. One broken event type must not delay the other 199.

---

## 2. Architecture and scale pressure tests

**A1. Build versus adopt.** Kafka Connect with a lake sink, Flink, Spark Structured Streaming, NiFi, or a purpose-built Spring Boot worker fleet: compare them for this workload. Which would you run in production and why? Regardless of your choice, what mechanism must any of them implement to deliver exactly-once into files?

**A2. Table partitioning.** Compare partitioning the tables by event-time hour, event-time day, and ingestion time. Consider query pruning, late data, file counts and reprocessing. What do you choose for the 5 hot tables and for the 195 cold ones?

**A3. Topic and partition layout under skew.** Five topics carry 60% of traffic. One producer team keys its events by `tenant_id` and one tenant is 30% of that topic. How many partitions for a hot topic, what key should lake-bound events use, and what does skew do to your workers?

**A4. Single points of failure.** Walk the path from Kafka to a queryable row. Name every component whose failure stops ingestion or freshness (do not forget the schema registry, the catalog and its backing database, and whatever commits on behalf of the workers). State the blast radius and mitigation for each.

**A5. Freshness versus efficiency.** The commit interval is the central dial. What improves and what degrades as you move it from 10 seconds to 1 minute to 15 minutes? Where do you set it, and is it the same for every table?

**A6. Reader isolation.** A query starts while a commit and a compaction are running on the same table. What does the reader see in (a) a plain directory-of-files table and (b) a snapshot-based table format? Why does this matter for the finance row-count requirement?

**A7. [Staff] Four-hour storage outage.** The lake storage is unavailable from 14:00 to 18:00. Describe what every component does during the outage, how large the backlog is, how long catch-up takes with your capacity, what catch-up does to file sizes and worker memory, and what would turn this into data loss.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. OOM under late-data skew.** A worker has a 6 GB heap and normally keeps about 6 Parquet writers open (3 tables x current and previous hour). A mobile SDK release causes clients to upload a week of buffered events. Within minutes workers die with `java.lang.OutOfMemoryError: Java heap space`, restart, and die again at the same place.
- Explain with numbers why late data, not volume, kills the worker.
- Why does the restart loop never make progress?
- Give three fixes and state what each costs.

**J2. Backpressure when the sink is slow.** Storage latency rises from 20 ms to 30 s per flush.
- Describe your threading model (who polls, who writes) and how backpressure propagates from storage back to Kafka without unbounded queues.
- What happens to the consumer's group membership if the poll thread is stuck in a storage call? (Mechanics are in topic 01; apply them.)
- Memory is also consumed before your code sees a record. Which consumer settings bound it, and what is the worst case for a worker that owns 50 partitions?

**J3. Heap sizing and collector choice.** This is a throughput workload with no user-facing latency.
- Estimate the allocation rate of a worker processing 60 MB/s of Avro.
- Build a heap budget for the 6 GB worker: what are the components?
- Which collector do you run and why is it not the same answer as for an authorization switch (topic 08)?
- Name two code-level changes that cut allocation substantially.

**J4. Killed with a healthy heap.** Pods are `OOMKilled` (exit code 137) with no `OutOfMemoryError` in the logs; heap usage was 60% of `-Xmx`. The container limit is 8 GB and `-Xmx` is 6 GB.
- Where is the memory going in a Parquet-writing, compressing, Kafka-consuming JVM?
- How do you measure it, and what are the limits of the JVM's own native memory tracking here?
- What do you change?

**J5. Pattern selection.** Today there is one 1,200-line class that decodes, validates, transforms, partitions and writes, with `if (sinkType == ...)` branches for the HDFS-Hive sink, the Iceberg sink and an S3 raw-archive sink.
- Restructure the record path as a Pipeline. What is a stage's contract and how are rejected records represented?
- Restructure the sinks with Template Method. Which steps are fixed in the base class and which are abstract? Why does the fixed skeleton matter for correctness here, not just tidiness?
- When would you prefer Strategy (composition) over Template Method (inheritance)?

**J6. [Staff] Rebalance and zombie writers.** A worker suffers a 90-second pause (GC, or a frozen node). The group rebalances and another worker takes over its partitions. The first worker wakes up, finishes writing its files and tries to commit them.
- What goes wrong if commits are "write files, then commit offsets to Kafka"?
- What should a worker do with half-written files in `onPartitionsRevoked`?
- Design the check that makes the zombie's late commit harmless without relying on timing.

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Files and offsets are a dual write.** The first implementation flushes Parquet files, then calls `consumer.commitSync()`.
- Enumerate the failure interleavings and state whether each yields duplicates, loss, or partial visibility.
- Why does reversing the order not help?
- A teammate proposes Kafka transactions with `read_committed`. What does that guarantee here and what does it not?
- State the two general techniques that do work.

**K2. Two-phase commit sink.** Design the commit protocol for 40 workers writing to the same hot table.
- Why should workers not each commit to the table directly once a minute?
- Describe phase one and phase two, what is durable after each, and where the consumed offsets are stored.
- Walk through: worker crashes after writing files but before reporting; coordinator crashes after the table commit but before recording that it committed; a report is delivered twice.
- [Staff] Two coordinators are briefly alive at once. What protects the table, and what residual risk remains?

**K3. HDFS versus object storage.** The classic sink writes to a temporary directory and renames into the partition directory on commit.
- Why is that safe-ish on HDFS and unsafe on S3-style object storage?
- Even on HDFS, what can a reader observe when a commit spans 12 partition directories?
- How does a table format's commit differ, and what does it require from the catalog?

**K4. The small-files problem.** After a month, queries on the hot tables take minutes to plan and the NameNode is paging the on-call for heap.
- Compute how many files a naive design produces per day and their average size.
- Explain each cost of small files: NameNode, query planning, table metadata, read performance.
- Give the fixes at write time and after the fact, and the conflict rules between compaction and concurrent ingestion.
- Which maintenance jobs must run besides compaction, and what breaks if each is skipped?

**K5. Schema evolution and poison records.** At 09:12 a producer team deploys a change. Consider three variants: (a) a new optional field; (b) a field's type changed from `string` to `long`; (c) a serializer bug emitting bytes with no valid schema id.
- For each: what should the ingest service do, automatically?
- Which registry compatibility mode do you enforce for lake-bound topics and why?
- Where do rejected records go, what metadata travels with them, and how do they get back into the table?
- When should the service stop instead of quarantining?

**K6. Consumer lag.** At 20:00 the largest topic's rate triples for two hours. Freshness alarms fire.
- With numbers, how quickly is the 5-minute SLO breached?
- What limits how fast you can scale out, and what does scaling cost while it happens?
- Lag is 60 hours' worth on one topic and retention is 72 hours. What do you do in the next 30 minutes?
- The consumer reports zero progress but the topic's end offset keeps growing and there are no errors. Name a cause specific to `read_committed`.

**K7. [Staff] Reprocessing and backfill.** A transformation bug wrote a wrong currency conversion into one table from 02:00 to 08:00 ingestion time. It is now 11:00.
- Why can you not simply "delete the 02:00–08:00 partitions and replay"?
- Design the reprocess so that readers see the old rows until the instant they see the corrected rows, with no window of missing or doubled data.
- How do you keep the backfill from starving live ingestion, and how does it interact with compaction?
- The bug is discovered 10 days later instead. What must you have built in advance?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Commit offsets after writing" as the exactly-once story; says Kafka transactions make the sink exactly-once; fixes OOM by raising the heap; has no answer for late data or small files |
| Senior | Correct dual-write interleavings; offsets stored atomically with the table commit; bounded open writers and memory-based flushing; correct small-files arithmetic and a compaction plan; safe schema-evolution rules with a quarantine path |
| Staff | All of the above plus: central committer with a contiguity check that fences zombies, honest residual risks, per-table commit intervals, lag measured against retention, atomic reprocessing keyed by source offsets, a raw archive for replay beyond retention, and a reasoned build-versus-adopt position |
