# 30 — Problem: Multi-Tenant Bulk API with Governor Limits (Salesforce)

**Self-test sheet. No answers here.** Reference guide: `30-solution-multi-tenant-bulk-api.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** record-lock contention between parallel batches, partial-success semantics inside a transaction, memory and long-running threads on a shared JVM, job-queue fairness across tenants.
**Patterns under test:** Chain of Responsibility (admission and governor limits), Template Method (batch operation skeleton).
**Owned elsewhere (cross-reference only):** tenant isolation of pools and tenant-aware indexing (topic 10), outbox (01), lock-ordering basics (03), `@Async` starvation (04), queue tables with `SKIP LOCKED` (07, 17), rebalance storms (01).

---

## 1. Business and scale context

### Problem statement

You own the **Bulk API** of a multi-tenant CRM platform. Tenants ("orgs") use it to load, update, upsert, and delete millions of records: nightly ETL from a data warehouse, one-off migrations, integrations. A client creates a **job** (object, operation), uploads CSV data, and closes the job. The platform splits the data into **batches**, processes them asynchronously against the tenant's data, and exposes per-record results: which rows succeeded, which failed and why.

All tenants share the same application servers and, within a database instance, the same tables (rows carry `org_id`). Interactive users of the same tenants are working in the same database while bulk jobs run. The platform protects itself and its tenants with **governor limits**: quotas and runtime ceilings that no tenant may exceed.

### Scale

| Metric | Value |
|---|---|
| Tenants (orgs) | 150,000; about 20,000 run bulk jobs on a given day |
| Tenant database instances | 100 (about 1,500 orgs each) |
| Jobs per day | 300,000 |
| Batches per day | 1.2 million (average 4 per job; the largest jobs have over 10,000) |
| Records per batch | up to 10,000 or 10 MB; average 2,500 |
| Records per day | 1.2M x 2,500 = 3 billion (average about 35,000/s) |
| Peak (top-of-hour nightly ETL, 4x) | about 140,000 records/s platform-wide |
| Hot instance at peak (10x the per-instance mean of 1,400/s) | about 14,000 records/s |
| Upload size limit per job | 150 MB of CSV |
| Average record size | 400 bytes of CSV, about 12 fields |
| Cost to apply one record (validation rules, indexes, triggers) | about 1.5 ms |
| Uploaded data | 3B x 400 B = 1.2 TB/day, retained 7 days |
| Result data | 3B x 100 B = 300 GB/day, retained 7 days |
| Job and batch metadata, 5 years | (1.2M x 500 B + 300K x 1 KB) x 365 x 5 = about 1.6 TB |

### Functional requirements

1. Create a job, stream-upload CSV, close or abort the job, poll status, download successful / failed / unprocessed record results.
2. Operations: insert, update, upsert (by external id), delete.
3. **Partial success**: a bad record fails alone; the other records in its batch are still applied. Each record gets exactly one result.
4. Concurrency mode per job: parallel (default) or serial.
5. Governor limits, modelled on the documented Salesforce ones: 10,000 records and 10 MB per batch, 15,000 batches per org per rolling 24 hours, a processing-time ceiling per batch, bounded retries.

### Non-functional requirements

1. No record is applied twice and no result is lost, across worker crashes, deploys, and retries.
2. One tenant's load cannot starve another's: a small job submitted behind a huge one starts within 30 seconds.
3. Bulk work must not degrade interactive traffic on the same database instance (p99 of interactive writes, replica lag).
4. API pods and workers must survive any single upload or batch, whatever its size or content.
5. Throughput target on a healthy instance: 10,000 records in about 15 seconds per worker slot.

---

## 2. Architecture and scale pressure tests

**A1. Job, batch, chunk.** The design has three nested units. What is each one the unit *of* (quota, scheduling, retry, transaction)? Justify 10,000 records per batch and a much smaller transaction size with arithmetic. What breaks if you collapse the three into one?

**A2. Upload path.** A client streams a 150 MB CSV. Where do the bytes go, and what do they never touch? How do you cut the stream into batches at record boundaries when a quoted field can contain newlines? Why is the raw data not stored in the relational database?

**A3. Fairness.** Tenant X submits 12,000 full batches at 01:00 on an instance that can run 24 batches at once. At 01:01 six hundred other tenants each submit a one-batch job. With a FIFO queue, how long do they wait? Define "fair" precisely for this system and design the scheduler that delivers it. Should a tenant's cap be hard or work-conserving?

**A4. Protecting interactive traffic.** Bulk and interactive requests hit the same database instance. Name three distinct resources bulk work can exhaust for interactive users and the control you put on each.

**A5. Single points of failure.** Walk the path: API, object storage, metadata database, quota store, scheduler, dispatch, workers, tenant database. For each, what stops when it fails, and what is the blast radius? Which component failing would produce *wrong results* rather than just delay?

**A6. Trade-offs.** (a) Job status is polled: how stale may it be, and what must never be stale? (b) Parallel mode is faster but sometimes much slower than serial mode. Explain how that is possible. (c) Smaller transactions versus throughput.

**A7. [Staff] "Make it all-or-nothing."** A large customer insists that a 5-million-record job must either fully apply or not at all. Explain why you will not implement that as one transaction, and what you offer instead.

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Upload out-of-memory.** The first version of the upload endpoint:

```java
@PutMapping(value = "/v1/jobs/{id}/data", consumes = "text/csv")
public ResponseEntity<Void> upload(@PathVariable UUID id, @RequestBody String csv) {
    List<Map<String, String>> rows = csvParser.parseAll(csv);
    batchService.splitAndStore(id, rows);
    return ResponseEntity.accepted().build();
}
```

API pods have a 4 GB heap. During the nightly window pods are killed with `OutOfMemoryError`, and tenants who were only polling job status get 502s.
- Estimate the heap one 150 MB upload costs in this code.
- Why does one tenant's upload fail other tenants' requests?
- Rewrite the path so memory per upload is bounded and small. How many concurrent uploads can a pod take, and how do you enforce that?
- The client uses chunked transfer encoding, so there is no `Content-Length`. How do you enforce the 150 MB limit?

**J2. Long-running job threads.** The first version processed a whole job in one `@Async` method on the API pod. Symptoms: a tenant with 8 large jobs blocks everyone else for hours; every deploy kills in-flight jobs, which restart from the first record and create duplicates.
- Redesign so that no unit of work outlives a deploy and nothing restarts from zero.
- Which timeouts must be aligned for graceful shutdown to work, and what are sensible values here?
- What does the worker do on `SIGTERM`, step by step?

**J3. Two workers, one batch.** A worker holds a 60-second lease on a batch and renews it from a heartbeat thread. The pod freezes for 90 seconds (GC, CPU throttling, a stalled node). The lease expires, the scheduler re-dispatches, a second worker starts. Then the first worker wakes up and carries on.
- Why does a dedicated heartbeat thread not prevent this?
- What exactly goes wrong if nothing else is in place?
- Design the fence. Where must the fencing check live, and why can it not live in the metadata database?

**J4. Per-tenant limits on a shared JVM.** Product asks for "a heap limit and a CPU-time limit per tenant transaction, like Apex governor limits." Tenants can configure validation formulas that run per record.
- What can a JVM enforce per tenant, and what can it only measure?
- A tenant's formula enters a tight loop. You call `Future.cancel(true)`. What happens? What about `Thread.stop()`?
- How do you actually bound memory and CPU per tenant in this service?
- [Staff] When is process-level isolation the only honest answer?

**J5. Chain of Responsibility for admission.** Before a batch is accepted it must pass: authorization on the object, payload limits, the rolling 24-hour batch quota, the concurrent-open-jobs cap, and the storage quota.
- Design the chain. In what order do the rules run, and why does order matter for correctness as well as cost?
- The quota rule passes and increments, then the storage rule rejects. What is wrong now, and how does the chain handle it?
- Two uploads from the same org pass the quota check simultaneously with one unit left. Fix it.
- Which limits do *not* belong in this chain, and where do they go?

**J6. Template Method for operations.** Insert, update, upsert, and delete share a skeleton: read a chunk, validate, resolve references, write in a transaction with partial success, record results, checkpoint.
- Show the abstract class: which method is `final`, which are abstract primitives, which are hooks.
- Why Template Method here rather than Strategy? When would you switch?
- Someone annotates the per-chunk method in the abstract class with `@Transactional`. What happens, and what do you use instead?
- Which of the skeleton's steps must run outside the transaction?

**J7. Ten times too slow.** A 10,000-record batch should take about 15 seconds. In production it takes 150. CPU on the worker and the database is low.
- Where is the time going? Give the arithmetic.
- List the fixes in order of payoff, and name the pgjdbc setting that matters.
- How does batching interact with partial success?
- [Staff] Would virtual threads help the worker fleet? What actually determines the right number of worker slots?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Record-lock contention.** A tenant inserts 2 million Contacts in 200 batches, parallel mode, 8 batches running at once. Each Contact belongs to an Account, and Account has a roll-up field `contact_count` maintained in the same transaction. 30% of the Contacts belong to one catch-all Account. The job crawls, and thousands of records fail with lock timeouts and deadlocks.
- Where precisely does the contended lock come from? Is the foreign key itself the problem on PostgreSQL? On MySQL/InnoDB?
- Show with numbers why 8 parallel workers perform like one, and why timeouts start firing.
- Where do the deadlocks come from?

**K2. Fixing K1.** Give at least four fixes at different layers (how records are grouped, how batches are scheduled, how the transaction is written, whether the roll-up is synchronous). For each: what it costs and whether the platform can apply it without the client's cooperation.

**K3. Partial success in PostgreSQL.** A chunk of 200 inserts runs in one transaction. Row 117 violates a unique constraint.
- What state is the transaction in, and what happens to rows 118–200?
- Compare: all-or-nothing per chunk; a savepoint per row; autocommit per row; try-the-set-then-bisect. Give the cost of each.
- What is the subtransaction-overflow hazard, and what number should you remember?

**K4. Retries and side effects.** Your partial-success strategy re-executes good rows after rolling back a failed attempt.
- Which tenant-visible side effects can fire more than once, and how do you prevent that?
- Which SQL errors are record failures and which are "retry the whole chunk"? What happens when the retries run out?

**K5. Exactly-once chunks.** A worker commits chunk 37 to the tenant database, then dies before recording progress in the metadata database. Another worker resumes the batch.
- For an insert job, what happens?
- Why is "update the checkpoint right after the commit" not a fix?
- Design the fix. What is the source of truth for progress, and how are result files produced so they are also exactly-once?

**K6. Chunk size and long transactions.**
- Why about 200 records per transaction? What goes wrong at 10,000, and at "one transaction per job"?
- A bulk *query* job exports 500 million rows with a single cursor open for two hours. What does that do to the database, and to the export if it runs on a replica?
- Design the chunking strategy for extracts.

**K7. Kafka and fairness.** A teammate proposes one topic `bulk.batches` keyed by `org_id` with 24 partitions and one consumer per partition.
- Repeat the A3 scenario under this design, with numbers.
- Why can Kafka not provide per-tenant fairness by itself? What role should it play, if any?
- A batch can take 10 minutes. What does that do to a consumer, and how do you avoid it?
- Does the dispatch message need a transactional outbox? Justify.

**K8. [Staff] The replica is 90 seconds behind.** Every night at 01:00 one instance's read replicas fall 90 seconds behind, and interactive users see stale data. The cause is bulk load, all within quota.
- Why do quotas not prevent this?
- Design the control loop. What signal, what actuator, what policy?
- A teammate suggests `synchronous_commit = off` for bulk transactions to cut latency. Under what condition is that safe in your design?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Reads the upload into memory; one transaction per batch or per job; FIFO queue; "use Kafka keyed by tenant for fairness"; treats a lock timeout as a bad record |
| Senior | Streaming upload with bounded memory; job/batch/chunk separation with arithmetic; correct account of the aborted-transaction problem and a workable partial-success strategy; leases with checkpoints; per-tenant round-robin scheduling; explains the parent-row lock and fixes it inside the transaction |
| Staff | All of the above plus: progress ledger in the tenant database as the fence and source of truth; subtransaction budget; grouping by parent at ingest and lock-aware scheduling; work-conserving fairness with a database-health control loop; refuses job-level atomicity and offers a staged alternative; knows what a JVM cannot enforce per tenant |
