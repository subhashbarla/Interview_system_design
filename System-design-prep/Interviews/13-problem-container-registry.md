# 13 — Problem: Container Image Registry (Docker)

**Self-test sheet. No answers here.** Reference guide: `13-solution-container-registry.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** heap blow-up and thread starvation while streaming multi-gigabyte uploads; resumable chunked-upload state across pods; concurrent tag updates and stale tag reads; garbage collection of unreferenced layers racing with pushes.
**Patterns under test:** Strategy (storage drivers), Proxy (pull-through cache).
**Owned elsewhere, cross-referenced only:** outbox and CDC (01), webhook retries and idempotency keys (02), lock ordering (03), cache stampede and virtual-thread pinning (06), direct-buffer leaks (08).

---

## 1. Business and scale context

### Problem statement

You own a hosted **container image registry** that implements the OCI distribution API. An image is a small JSON **manifest** that lists a config blob and an ordered set of **layer** blobs, each identified by the SHA-256 digest of its content. A **tag** (`latest`, `v1.4.2`) is a mutable name inside a repository that points at one manifest digest.

A push uploads any layers the registry does not already have, then uploads the manifest, then moves the tag. A pull resolves a tag to a manifest and downloads the layers the client is missing. Layers are deduplicated by digest across the whole registry, storage is expensive, and CI systems create and abandon images all day, so the registry must also **delete what nothing references any more** — without ever deleting something a push is about to reference.

```
client                       registry
  | HEAD  /v2/acme/api/blobs/sha256:aa..      -> 200 (already there, skip)
  | POST  /v2/acme/api/blobs/uploads/         -> 202 Location: .../uploads/<uuid>
  | PATCH .../uploads/<uuid>  (bytes)         -> 202 Range: 0-N
  | PUT   .../uploads/<uuid>?digest=sha256:bb -> 201
  | PUT   /v2/acme/api/manifests/latest       -> 201 Docker-Content-Digest: sha256:cc..
```

### Scale (design assumptions)

| Metric | Value |
|---|---|
| Repositories | 20 million |
| Manifest requests (pulls and "is it current?" checks) | 500 million/day (average 5,800/s, peak 30,000/s) |
| Pulls that download layer data | about 10%, averaging 50 MB: 50M x 50 MB = 2.5 PB/day, about 29 GB/s average egress |
| Pushes | 1.5 million/day (average 17/s, peak 300/s at the top of the hour) |
| Layers per image | 8 on average |
| Layers actually uploaded per push (the rest already exist) | 1.5, average 20 MB, p99 1.5 GB, hard cap 20 GB |
| New blob bytes | 1.5M x 1.5 x 20 MB = 45 TB/day; 520 MB/s average ingress, 2.6 GB/s (about 21 Gbit/s) at a 5x peak |
| Blob storage, 5 years | 45 TB x 365 x 5 = about 82 PB if nothing is deleted; about 33 PB if garbage collection reclaims 60% |
| Manifest rows | 2 million/day (including multi-architecture indexes): 3.65 billion in 5 years, about 3 KB each = about 11 TB |
| Manifest-to-layer reference rows | 2M x 8 = 16 million/day: about 29 billion in 5 years |
| Blob metadata rows | 2.25 million/day: about 4.1 billion in 5 years |

### Functional requirements

1. OCI distribution API: blob upload (monolithic and chunked, resumable), blob existence check, cross-repository mount, manifest put/get/delete by tag or digest, tag listing.
2. Verify every blob against the digest the client declares before it becomes visible.
3. Tags are mutable by default; a repository can be configured with immutable tags.
4. Pull-through cache mode: a repository can mirror an upstream registry on demand.
5. Retention and garbage collection: untagged manifests expire; unreferenced blobs are deleted.
6. Emit events (manifest pushed, tag updated, manifest deleted) to customer webhooks and to internal consumers (vulnerability scanner, search, replication).

### Non-functional requirements

1. Manifest GET p99 under 50 ms; the registry service never proxies layer bytes on the download path.
2. Pull availability 99.99%; push availability 99.9%.
3. **Integrity invariant:** the registry never serves a manifest that references a blob it cannot serve.
4. A push acknowledged with 201 is durable. A tag read after a successful push returns the new digest.
5. An interrupted upload of a large layer resumes from the last acknowledged byte, on any pod.
6. Storage for unreferenced content is reclaimed within 7 days.

---

## 2. Architecture and scale pressure tests

**A1. Keeping bytes off the service.** Egress averages 29 GB/s. How do pulls get layer data without it flowing through your Spring Boot pods? What does the client see on the wire? Name three things that break or get harder with your approach (think authentication, private repositories, restrictive networks, and link lifetime).

**A2. Global deduplication versus tenant isolation.** Layers are deduplicated by digest across all 20 million repositories, but access control is per repository. Where does blob metadata live relative to repository metadata, and what is the shard key for each? A user with no access to `bank/core` sends `POST /v2/evil/x/blobs/uploads/?mount=sha256:<digest>&from=bank/core`. What must happen, and what is the vulnerability if `HEAD` and mount consult a global "does this digest exist" table?

**A3. Failure points on the upload path.** A 6 GB layer is 4 GB into its upload. Walk through what happens, and what the client must do, when: the pod handling the stream is killed; the client's connection drops; the object store rejects a part; the client simply never comes back. What accumulates in the object store if you do nothing?

**A4. One very hot repository.** A popular base image receives 10,000 manifest requests per second, most of them tools polling "has `latest` changed?". What do you cache, for how long, and keyed by what? Why is a manifest fetched by digest a different caching problem from a manifest fetched by tag? How do you make the polling requests nearly free?

**A5. Consistency versus availability.** Classify these as "must be strongly consistent" or "may be stale": tag-to-digest resolution right after a push; manifest validation at push time; tag listing; pull counts; search; garbage-collection decisions. Then explain this incident: CI pushes `api:latest`, gets 201, immediately triggers a deploy, and the cluster rolls out **the previous build**.

**A6. Latency versus throughput on uploads.** Choose the part size you buffer before writing to the object store. What does it trade against (memory per stream, object-store request count and limits, progress lost on failure, checkpoint frequency)? What does inline SHA-256 verification cost in CPU at 2.6 GB/s, and what do you gain by paying it during the upload rather than after?

**A7. [Staff] Multi-region and the blast radius of deletion.** You replicate metadata and blobs to a second region asynchronously. (a) A pull in the second region gets a manifest and then a 404 on one of its layers. Why, and how do you prevent it? (b) The home region is lost; what happens to pushes acknowledged in the last minute? (c) Garbage collection is the only component in this system that destroys customer data. A bug in it ships on Friday. What have you built in advance so that this is a recoverable incident and not a company-ending one?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Heap blow-up.** The first implementation of the chunk endpoint:

```java
@PatchMapping("/v2/{namespace}/{repo}/blobs/uploads/{uploadId}")
public ResponseEntity<Void> patch(@PathVariable UUID uploadId, @RequestBody byte[] chunk) {
    uploads.append(uploadId, chunk);          // appends to a ByteArrayOutputStream kept per upload
    return ResponseEntity.accepted().build();
}
```

Pods run with a 4 GB heap. It passes every test. In production, pods die with `OutOfMemoryError` whenever a machine-learning team pushes, and each death fails dozens of unrelated uploads.
- Explain why, with numbers. (Hint: how does the standard Docker client send a 1.2 GB layer?) What happens for a layer over 2 GB even with an enormous heap?
- Rewrite the data path so memory per upload is constant. What is the per-pod memory formula, and what bounds it?
- Why do you pool the buffers instead of allocating one per request?
- You must reject an upload early (quota exceeded) while the client is still sending 5 GB. What does the server do with the rest of the body, and which Tomcat setting is involved?

**J2. Slow uploaders starve everything else.** Each pod has 200 Tomcat platform threads and serves both the upload API and the manifest API. At the top of the hour, 150 CI runners behind slow links each start pushing a 500 MB layer at about 1 MB/s. Manifest GET p99 on those pods goes from 8 ms to several seconds, with CPU under 20%.
- Explain the mechanism.
- Give the structural fix and the timeouts you set.
- A teammate proposes virtual threads for the upload path. What does that fix here, and what becomes the limiting resource instead?

**J3. Resumable upload state.** Requests for one upload session can land on different pods, and the registry must verify the SHA-256 of the whole layer at the end.
- `java.security.MessageDigest` cannot export its internal state. Give three ways to verify the digest of an upload that spans requests and pods, with the cost of each, and pick one.
- What exactly is in the upload session record, and where is it stored?
- A client times out on a PATCH and retries it while the original request is still streaming on another pod. How do you stop two writers from corrupting the session? What does each of them see?
- A client's PATCH succeeded on the server but the response was lost; it resends the same byte range. What status and headers do you return, and how does the client recover?
- A pod pauses for 90 seconds (GC, node freeze), another pod takes over the session, then the first pod wakes up and writes its part. Is the layer corrupted?

**J4. Committing a verified blob.** The final `PUT ...?digest=sha256:...` arrives.
- The object store has no atomic rename, and with chunked uploads you do not know the digest until the end. How do you make sure a content-addressed key can never hold content that does not match its address?
- Two clients finish uploading the same new digest at the same moment. What happens to each upload and to storage?
- The computed digest does not match the declared one. What do you return and what do you clean up?

**J5. Strategy: storage drivers.** The registry must run on S3, on Google Cloud Storage, and on a local filesystem for on-premises customers.
- Define the `BlobStore` strategy interface. Which operations do not map cleanly across backends, and how do you stop those differences leaking into every caller?
- How is the implementation selected, and what would you need in order to migrate a live registry from one backend to another?

**J6. Proxy: pull-through cache.** A repository can mirror an upstream registry.
- Show how the Proxy pattern structures this: what is the common interface, what does the proxy add, and why is this Proxy rather than Decorator or Strategy?
- A new upstream release is announced and 2,000 nodes pull the same uncached 800 MB layer within a second. What happens with a naive implementation, and what do you build instead?
- The first client disconnects halfway through a cold layer. What should happen to the cache fill?
- The upstream registry is down or returns 429. What do you serve for a request by digest, and for a request by tag?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Concurrent tag updates.** Two CI pipelines push `acme/api:latest` at the same time. Pipeline A built an older commit but finishes last.
- Write the SQL that moves a tag. What does the database guarantee, and what does it not?
- What do "immutable tags" look like in SQL, and what HTTP response does the loser get?
- What can the registry offer a customer who wants "do not let an older build overwrite a newer one"?
- Relate this to the incident in A5: what should clients deploy by?

**K2. The manifest PUT transaction.** List, in order, everything the manifest PUT must do in one local transaction.
- A client retries the same manifest PUT three times after timeouts. Why is this naturally idempotent, with no idempotency-key table?
- How do you verify that every layer in the manifest exists **and is accessible from this repository**?
- Two pushes to one repository share six base layers. An earlier design locked each layer's link row with `SELECT ... FOR UPDATE` during validation and deadlocked regularly. Why, and what lock strength do you actually need?

**K3. The garbage-collection race.** The classic collector is mark-and-sweep: walk every manifest, mark every blob it references, delete every blob that is unmarked.
- Draw at least three distinct timelines in which a collector running concurrently with pushes produces a manifest that references a deleted blob. Include the case where the client never uploaded anything.
- When is the damage discovered, and by whom?
- Why does the open-source registry require read-only mode for garbage collection, and why is that not available to you?

**K4. Designing online garbage collection.** Design a collector that runs while pushes continue.
- A first attempt validates the manifest with `SELECT ... FOR SHARE` on the layer link rows, and the collector deletes link rows with `DELETE ... WHERE NOT EXISTS (referencing manifest)`. Under PostgreSQL `READ COMMITTED` this still loses data. Explain exactly why a lock is not enough.
- Give two correct mechanisms for the within-shard case.
- Blob metadata is global and repository metadata is sharded, so no single transaction or foreign key spans them. Design the protocol that decides a blob is unreferenced **everywhere** and deletes it, and state the assumption its safety rests on.
- A push finds its digest in the middle of being deleted. What happens?

**K5. [Staff] Collection at scale, and proving it is safe.**
- Full mark-and-sweep must read 29 billion reference rows. What do you do instead?
- Why not keep a reference count on each blob?
- What invariant do you check continuously in production, and how?
- Which metrics tell you the collector is too aggressive, and which tell you it is falling behind?

**K6. Events: durable versus lossy.** The registry emits events to Kafka.
- Which events must exist if and only if the transaction committed, and how are they published? (Name the mechanism; do not re-derive it.)
- Pull events arrive at 30,000/s. Why must they not use the same mechanism? What delivery guarantee do you choose for them, and what key?
- A collector needs to know "this manifest was deleted, review its layers". Kafka event or database queue row? Why?

**K7. Idempotent, order-tolerant webhooks and consumers.** A customer's deploy system subscribes to `tag.updated`.
- The dispatcher delivers at-least-once. What is in the payload and headers so the receiver can deduplicate?
- `latest` moved to build 12, then to build 13. Delivery of 12 failed and was retried after 13 succeeded. The customer deployed 12 over 13. What do you put in the event, and what do you offer subscribers, so this cannot happen?
- The vulnerability scanner takes 3 minutes per image and the same base image is pushed to 1,000 repositories. What is its deduplication key, and where must the scan not run?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Reads uploads into memory or proxies downloads through the service; stores upload progress in pod memory; says "run GC at night"; treats tags as immutable facts |
| Senior | Constant-memory streaming with a concurrency bound; session state with compare-and-set on the offset; redirect-based downloads; correct tag upsert and read-your-writes story; can draw the GC race and propose a grace period plus a database-enforced reference check |
| Staff | All of the above plus: explains why a row lock alone does not stop the collector; designs the cross-shard blob deletion protocol and names its timing assumption; makes deletion reversible and rate-limited; separates durable from lossy events; handles the manifest-before-blobs ordering in replication |
