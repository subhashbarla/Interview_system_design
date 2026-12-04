# 14 — Problem: File Sync Metadata Service (Dropbox)

**Self-test sheet. No answers here.** Reference guide: `14-solution-file-sync-metadata.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** journal ordering and cursor gaps; deadlocks and cycles on directory moves; block dedup reference counting racing with garbage collection; long-poll notification fan-out (memory per client, lost wake-ups, reconnect storms).
**Patterns under test:** Command (journal operations), Memento (file versions).

---

## 1. Business and scale context

### Problem statement

You own the **metadata service** of a file sync product. File *content* is split by clients into 4 MB blocks, addressed by SHA-256, and stored by a separate block store. Your service owns everything else: the tree of files and folders, which blocks make up each file version, the ordered history of changes, and telling every connected device "something changed, come and get it".

The unit of sync is a **namespace**: a user's root folder, or a shared folder (which is mounted into each member's tree). Every change to a namespace is appended to that namespace's **journal** with a monotonically increasing journal id (`jid`). A device syncs by holding a **cursor** (the last `jid` it has applied per namespace), asking for everything after it, and then long-polling until there is more.

```
Device A: commit(ops) ------------> journal: ... 101, 102, 103
Device B: delta(cursor=100) <------ entries 101..103, new cursor 103
Device B: longpoll(cursor=103) ---- parked until jid 104 exists
```

### Scale

| Metric | Value |
|---|---|
| Registered users | 700 million |
| Daily active users | 60 million |
| Devices connected (long-polling) at peak | 100 million |
| Namespaces | 2 billion (roots plus shared folders) |
| Journal entries per day | 1.2 billion (average 14,000/s, peak 40,000/s) |
| Commit transactions (about 4 entries each) | peak 10,000/s |
| Delta reads | peak 150,000/s |
| Long-poll requests (90 s timeout) | 100M / 90 s = about 1.1 million/s |
| Journal entry size | about 400 bytes (including a short block list) |
| Journal storage, 5 years, no compaction | 1.2B x 400 B x 365 x 5 = about 876 TB before replication |
| Live files and folders | 400 billion x 250 B = about 100 TB before replication |
| Largest namespaces | 50 million entries; 20,000 members |

### Functional requirements

1. Commit a batch of operations to a namespace: create/update file (with its block list), create folder, move/rename, delete, restore an old version.
2. Detect conflicting edits; never silently discard a user's data.
3. `delta(cursor)`: return all changes after the cursor, in order, with a new cursor.
4. Long-poll: tell a device promptly that a namespace it follows has changed.
5. Version history: restore any version from the last 180 days.
6. Block deduplication: identical blocks are stored once, across files and users; unreferenced blocks are eventually deleted.

### Non-functional requirements

1. Commit latency p99 under 200 ms; delta p99 under 100 ms.
2. **A device that follows its cursor must converge to the server's state. No change may be skipped, ever.**
3. **A committed file must never reference a block that has been deleted.**
4. Change notification delay p99 under 2 seconds; notifications may be lost, sync correctness may not depend on them.
5. Availability 99.99% for commit and delta.

---

## 2. Architecture and scale pressure tests

**A1. Shard key.** Compare sharding the journal by `user_id`, by `namespace_id`, and by hash of the file path. A shared folder has 300 members. What does each choice do to commit transactions and to `delta`? A user's tree spans their root plus 40 mounted shared folders — how is one user's sync served?

**A2. Skewed namespaces.** The numbers above imply about 20 commit transactions per second per database cluster on average. So what actually drives the shard count? One enterprise namespace has 50 million entries and 20,000 members. What breaks first, and what do you do about it?

**A3. Single points of failure.** Walk the commit path, the delta path, and the notification path. For each component, say what stops when it fails and whether correctness or only freshness is affected.

**A4. Consistency versus availability.** Classify: journal append, delta read, notification, block existence check, "latest jid" cache. A delta read is served from a replica that is 2 seconds behind — is that a correctness problem? Under what precise condition would it become one?

**A5. Latency versus throughput.** A client imports a folder of 100,000 small files. Compare one commit per file with batched commits of 1,000 operations. What do you gain, what do you give up, and how do you report results when operation 417 conflicts?

**A6. Notification routing.** A commit lands on some metadata pod. The devices that care are parked on arbitrary notification nodes among 400. Design how the event reaches the right nodes. Compare (a) a subscription registry mapping namespace to nodes with (b) every node consuming the whole change stream and filtering locally. Show the numbers for each.

**A7. [Staff] Cross-namespace move.** A user drags a folder of 2 million files from their personal root into a team shared folder. The two namespaces live on different shards. No block data needs to move. Design the metadata operation: what are the intermediate states a device can observe, which anomaly do you allow (file visible in both places, or in neither), and how does it recover from a crash half-way?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Thread-per-connection long-poll.** The first implementation:

```java
@GetMapping("/v2/longpoll")
public LongPollResponse longpoll(@RequestParam long nsId, @RequestParam long cursor) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 90_000;
    while (System.currentTimeMillis() < deadline) {
        if (journalRepo.latestJid(nsId) > cursor) return LongPollResponse.changed(nsId);
        Thread.sleep(1_000);
    }
    return LongPollResponse.unchanged();
}
```

Tomcat has 200 threads; each pod is meant to hold 250,000 devices.
- How many devices does a pod actually serve, and what do the rest see?
- Compute the database query rate this design generates at 100 million devices.
- "Raise `server.tomcat.threads.max` to 250,000" — give the arithmetic for why not.
- What are the realistic options on Java 21, and what does each cost per parked connection?

**J2. The waiter registry.** The rewrite parks requests asynchronously:

```java
private final Map<Long, Set<Waiter>> byNs = new ConcurrentHashMap<>();

public Mono<LongPollResponse> park(long nsId, long cursor) {
    if (latest.jid(nsId) > cursor) return Mono.just(LongPollResponse.changed(nsId));
    Waiter w = new Waiter(nsId, cursor);
    byNs.computeIfAbsent(nsId, k -> ConcurrentHashMap.newKeySet()).add(w);
    return w.mono().timeout(Duration.ofSeconds(90), Mono.just(LongPollResponse.unchanged()));
}

public void onChange(long nsId, long jid) {
    Set<Waiter> set = byNs.get(nsId);
    if (set == null) return;
    set.forEach(w -> w.complete(LongPollResponse.changed(nsId)));
    if (set.isEmpty()) byNs.remove(nsId);
}
```

After three days the heap is full and the pod is killed. Separately, support reports devices that "took 90 seconds to notice a change" a few times a day.
- Find the memory leak. Which entries are never removed, and on which paths?
- Find the lost wake-up. Give the exact interleaving.
- Find the race between adding a waiter and removing an empty set.
- Rewrite the registration so that all three are fixed.

**J3. Half a million timers.** Each parked request needs a 90-second timeout. A colleague schedules one task per waiter on a `ScheduledThreadPoolExecutor` and cancels it when the waiter completes early.
- What data structure backs that executor and what does each schedule and cancel cost?
- What happens to cancelled tasks by default, and why does that matter here?
- Describe a hashed wheel timer and why it suits this workload. What precision do you give up?

**J4. Reconnect storm.** You deploy the notification tier. Each node drops 250,000 connections when it restarts. Ten minutes into the rollout the *metadata databases* page for CPU, although the deploy did not touch them.
- Explain the chain from a notification deploy to database load, with numbers.
- Fix it on the server side and on the client side.
- A restarted node has no memory of what changed while it was down. How do its newly registered waiters avoid sleeping through a change they missed?

**J5. Command and Memento.** Model journal operations and version history.
- Show the Command abstraction for `Upsert`, `Move`, `Delete`, `Restore`, and write `Move` in full, including the check that prevents a folder being moved into its own descendant.
- Why should a conflict be a *result* and not an exception in a batched commit?
- Where is the Memento? How does "restore version from three weeks ago" work without rewriting history, and what does it require of the block store?
- What can you rebuild by replaying the journal, and when is that useful?

**J6. The commit transaction.** A commit of 1,000 operations is implemented as one `@Transactional` method that, per operation, calls the block store over HTTP to verify the blocks exist, then saves JPA entities.
- List what is wrong with this, briefly, and point to the earlier topics that own each issue.
- Design the commit so that the transaction contains only local SQL. What exactly happens before it, inside it, and after it?
- A commit succeeds but the response is lost; the device retries. Without protection, what does the user see in their folder? Fix it.

**J7. [Staff] Garbage collection on a long-poll node.** A notification node holds 250,000 waiters, each living up to 90 seconds, on G1 with an 8 GB heap. Young collections are fast but old-generation occupancy saw-tooths and mixed collections run constantly.
- Why does this workload defeat the generational assumption?
- Estimate the steady-state heap for waiters and the churn rate.
- Give three remedies at different layers (object design, collector tuning, collector choice).

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Journal ids from a sequence.** The journal's `jid` comes from a database sequence, assigned at insert. Two commits to the same namespace run concurrently. A device with cursor 100 calls `delta` and receives entry 102 with new cursor 102. Entry 101 commits 30 ms later.
- What has the device lost, and when will it find out?
- Why does a timestamp-based cursor have the same flaw, plus another?
- Design `jid` allocation so that, per namespace, id order equals commit order with no gaps. What does it cost?
- Why is a contiguous, gap-free prefix also what makes replica reads safe?

**K2. Hot namespace.** A migration tool commits to one 20,000-member team namespace at 300 transactions per second. Each commit transaction takes 8 ms while holding the namespace's write lock. Pods have a 20-connection pool. Within a minute, commits to *unrelated* namespaces start failing with connection-acquisition timeouts.
- Explain with arithmetic.
- Give the fixes at three layers: timeouts, admission before a connection is taken, and the shape of the workload.

**K3. Directory move deadlocks and cycles.** An earlier design took row locks on the nodes involved in a move, with no namespace-level lock.
- T1 moves `/a` into `/b`; T2 moves `/b` into `/a`, concurrently. Describe the two bad outcomes: one is a deadlock, the other is worse.
- A user moves a folder from namespace X to namespace Y while another moves a folder from Y to X (same shard). Why does a per-namespace lock not prevent this deadlock, and what does?
- A batched commit inserts files named `A` then `B` into a folder; another inserts `B` then `A`. With a unique index on `(parent, name)`, where does the deadlock come from?
- What does your service do when the database reports a deadlock?

**K4. Path-keyed schema.** The legacy table is keyed by full path: `(ns_id, path)`. A user renames a top-level folder containing 2 million descendants.
- What does the database have to do, and what are the consequences for locks, replication, and the journal?
- Redesign the schema so that a rename or move is O(1). What becomes more expensive in exchange, and how do you mitigate that?
- How does the new schema change which concurrent operations conflict (for example: Alice edits a file while Bob moves its parent folder)?

**K5. Conflict resolution.** Two devices edit the same file offline and reconnect.
- What does each device send, what does the server compare, and what is the outcome for each?
- Decide and justify the policy for: edit versus edit, edit versus delete, move versus edit, create versus create with the same name, and names differing only by case.
- Why must the comparison happen under the same lock that allocates `jid`?

**K6. Block reference counts.** Blocks carry a `refcount` in the block index (a different database, sharded by block hash). Commit increments it for each referenced block; deleting a version decrements; a sweeper deletes blocks at zero.
- A commit says "blocks already exist", and a week later the file cannot be downloaded. Give two different interleavings that produce this.
- Which direction of error is tolerable, and how does that dictate the order of operations?
- The all-zero block and a popular installer's blocks are referenced thousands of times a second. What happens to their rows?
- Design a deletion scheme that cannot delete a block referenced by a committed file, even with crashes and lag.
- [Staff] Cross-user dedup lets a client learn whether *someone* already has a block by asking "do you have hash H?". Why is that a problem and what are the options?

**K7. Notification ordering and loss.** Change notifications flow through Kafka to the notification nodes.
- A node receives "namespace 7 is at jid 105" and then "namespace 7 is at jid 104". Does it matter? What must the notification contain and not contain for the answer to be no?
- A notification is lost entirely. Trace how the device still converges, and how long it can take.
- A device is told "changed", calls `delta` against a replica that is behind, gets nothing, and long-polls again. Describe the loop and break it.
- Should notification nodes use a consumer group? What offset do they start from after a restart?

**K8. [Staff] Cursor expiry and journal compaction.** Storing every journal entry forever costs 876 TB over five years, and a laptop returns after two years offline with a cursor from then.
- What can be compacted away without breaking cursor semantics, and what must be kept for version history?
- How does the server recognise a cursor it can no longer serve, and what does the device do?
- A full re-listing of a 50-million-entry namespace takes many paginated requests while commits continue. How do you make the result consistent without holding a snapshot open?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Cursor is a timestamp or a global sequence value; long-poll on request threads; path-keyed rows; reference count decremented synchronously with deletion at zero; correctness depends on notifications arriving |
| Senior | Per-namespace gap-free `jid` under a namespace lock, with the cost stated; id-based tree with cycle check; conflicts returned per operation; async long-poll with correct deregistration and register-then-check; notifications treated as hints; leak-biased block lifecycle |
| Staff | All of the above plus: sharding driven by storage and skew rather than QPS; cross-namespace move as a recoverable saga with a chosen anomaly; reconnect-storm control end to end; two-phase block deletion with a grace period tied to measured lag; cursor expiry and consistent re-listing; dedup side-channel awareness |
