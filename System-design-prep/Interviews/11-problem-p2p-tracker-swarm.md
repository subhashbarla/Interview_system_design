# 11 — Problem: Tracker and Swarm Coordination (BitTorrent)

**Self-test sheet. No answers here.** Reference guide: `11-solution-p2p-tracker-swarm.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** blocking the Netty event loop, GC collapse from huge on-heap peer maps (and when to go off-heap), soft in-memory state versus durable state with snapshotting, lossy versus durable ingestion of the announce-stats stream.
**Patterns under test:** Reactor, Flyweight.

---

## 1. Business and scale context

### Problem statement

You own the **tracker**: the rendezvous service of a BitTorrent swarm. A client periodically *announces* "I am peer `ip:port`, participating in torrent `info_hash`, here are my cumulative uploaded/downloaded/left counters" and receives a random sample of other peers in the same swarm. The tracker never touches file data. It answers two questions, very fast, for a very large number of clients: *who else is in this swarm?* (announce) and *how big is this swarm?* (scrape).

The tracker runs in two modes on the same code:

- **Public:** anyone may announce any `info_hash`. Peer lists only.
- **Private:** each user has a secret passkey in the announce URL; only registered torrents are served, and the cumulative counters feed **ratio accounting** (upload/download credit per user), which users care about a great deal.

Protocols: the UDP tracker protocol (BEP 15: connect handshake, then 98-byte announce requests and compact responses of 6 bytes per IPv4 peer) and HTTP announce (BEP 3 with compact responses, BEP 23).

### Scale

| Metric | Value |
|---|---|
| Active torrents | 15 million |
| Peer entries (peer x torrent) | 150 million (average 10 per torrent, heavy tail; largest swarm 2 million) |
| Of which private-mode peers | 20 million, belonging to 5 million users |
| Announce interval | 1,800 s |
| Announces | 150M / 1,800 s = about 83,000/s average; peak 3x = 250,000/s |
| Scrapes | 10,000/s |
| Transport mix | 85% UDP, 15% HTTP |
| Announce request / response | 98 bytes / 20 + 6 x 50 peers = 320 bytes (plus 28 bytes of IP+UDP header each way) |
| Peak bandwidth | 250,000 x (126 + 348) bytes = about 118 MB/s = about 950 Mbit/s |
| Private announces (ratio stream) | 20M / 1,800 s = about 11,000/s |
| Peer state kept for 5 years | none — entries expire about 45 minutes after the last announce |
| Stats storage, 5 years | sampled raw events 7 days (about 14 GB/day); daily per-torrent rollups about 0.5 TB; ratio ledger tens of GB |

### Functional requirements

1. Announce: upsert the peer in the swarm, handle `started` / `completed` / `stopped` events, return up to `numwant` (default 50, capped) random peers, plus seeder and leecher counts and the next announce interval.
2. Scrape: seeders, leechers and completed count for one or more torrents.
3. Expire peers that stop announcing.
4. Private mode: validate the passkey, serve only registered torrents, and account uploaded/downloaded per user.
5. Publish announce statistics for swarm-health analytics and ratio accounting.

### Non-functional requirements

1. Server-side processing p99 under 5 ms; no request may wait on a disk or a remote call.
2. A restart or node loss must not empty swarms for longer than a few minutes of degraded peer discovery.
3. Peer lists may be slightly stale. Ratio accounting must not double-count, and its loss must be bounded and explainable.
4. The tracker must not be usable as a UDP amplification reflector.
5. Bandwidth and CPU, not correctness, are the capacity limits: the design must be able to shed and slow clients down.

---

## 2. Architecture and scale pressure tests

**A1. Partitioning and routing.** You run several tracker nodes. Why must all peers of one torrent meet on the same node, and what goes wrong for small swarms if clients are simply spread by DNS round robin with no further routing? Design the routing for UDP, where the connect packet carries no `info_hash` and the announce packet may arrive at a different node than the connect did.

**A2. The giant swarm.** A popular release creates a 2-million-peer swarm in an hour. Compute its announce rate. Is that the problem? Identify what actually gets expensive (think about choosing 50 random peers, about what a seeder should receive, and about memory layout), and how you keep an announce on this torrent as cheap as one on a 3-peer torrent.

**A3. Single points of failure and soft state.** A node holding one sixth of the swarms dies. What does a client of an affected torrent experience over the next 30 minutes, with and without a warm replica? Which mechanisms outside your service soften the blow, and why does that change how much you should spend on durability?

**A4. Consistency versus availability.** Classify: peer lists, seeder/leecher counts, completed counts, passkey validity, ratio accounting. For each, say what staleness or loss costs and which guarantee you would pay for.

**A5. The tracker controls its own load.** Peak bandwidth is close to 1 Gbit/s and you are being asked to absorb a 2x traffic increase with no new hardware this week. Which protocol fields are your load levers, how quickly does each take effect, and what is the trap in raising the announce interval without touching anything else?

**A6. Abuse.** (a) Explain UDP amplification with this protocol's numbers and how the connect handshake prevents it. Design the connection id so that it needs no server-side state and works across nodes. (b) A client announces with an `ip` parameter naming a victim. What do you do?

**A7. [Staff] Cold start and deploys.** The whole fleet was down for 40 minutes. Describe the traffic shape when it returns and what swarms look like for the first half hour. Then: how do you deploy a new build of a process holding several gigabytes of in-memory state every week without users noticing?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Blocking the event loop.** The UDP handler, running on Netty event loops (16 of them), does this for private announces:

```java
User user = passkeyCache.getIfPresent(passkey);
if (user == null) {
    user = jdbcTemplate.queryForObject(
        "SELECT id, enabled FROM users WHERE passkey = ?", USER_MAPPER, passkey);   // usually 2 ms
    passkeyCache.put(passkey, user);
}
```

After a deploy (cold cache) throughput drops by more than 90% for *all* torrents, public ones included. A week later the database has a slow hour (200 ms per query) and the tracker effectively stops answering, although CPU is nearly idle.
- Explain both incidents with arithmetic.
- Where do the unanswered packets go, and which operating-system counter proves it?
- Give the fix. Then give the better fix that removes the database from the request path entirely.
- An attacker sends announces with random passkeys. What happens to your first fix?

**J2. Hidden blockers.** List at least six other ways a seemingly innocent line blocks an event loop in this service. For each, say how you would notice. What tooling catches these in tests rather than in production? What happens if handler code calls `future.sync()` on its own event loop?

**J3. GC collapse.** The first implementation:

```java
Map<InfoHash, Map<PeerKey, Peer>> swarms = new ConcurrentHashMap<>();
// Peer { InetSocketAddress address; byte[] peerId; long uploaded, downloaded, left, lastSeenMillis; boolean seeder; }
```

With 150 million peers the process needs a 48 GB heap. G1 concurrent cycles take most of a minute, mixed pauses reach 800 ms, and roughly once a day a full collection freezes the tracker for over a minute.
- Estimate bytes and object count per peer. Why does crossing 32 GB make it worse?
- Give three independent reasons this workload is close to a worst case for a generational, region-based collector.
- Would switching to ZGC fix it? What would you still be paying?
- UDP has no backpressure. What happens to packets during a 400 ms pause, and during a 60 s pause? Use numbers.

**J4. Flyweight and data layout.** Redesign the peer store so that a peer costs about 8–16 bytes and zero objects.
- What does a compact announce response actually need per peer? What can be dropped or coarsened?
- Show the encoding and the per-swarm structure. Where is the Flyweight, and what is intrinsic versus extrinsic state here?
- How do you expire 150 million entries without 150 million timers and without a stop-the-world sweep?
- Most torrents have fewer than five peers. What dominates memory then, and what do you do about it?

**J5. Off-heap.** A colleague wants to move everything into off-heap memory "because GC".
- After J4, is that still necessary? What does the collector do with a `long[]`?
- Compare primitive arrays on heap, direct `ByteBuffer`s, the foreign memory API (`MemorySegment`), and an off-heap map library.
- What new failure modes does off-heap introduce, and how do you observe memory you can no longer see in a heap dump?

**J6. Reactor and the threading model.**
- Describe the Reactor pattern as Netty implements it. Why is a single `DatagramChannel` a one-core bottleneck, and how do you scale UDP across cores?
- Swarm state is shared between event loops. Compare lock striping, handing each request to an owning thread, and a single global lock. Is taking a lock on an event loop "blocking"? Where is the line?
- A teammate proposes replacing Netty with blocking sockets and one virtual thread per datagram on Java 21. Evaluate.
- Where does Spring Boot belong in this process, and where does it not?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. What is durable?** For each of: peer lists, torrent registry, users and passkeys, completed counts, per-user ratio totals — choose in-memory only, in-memory with snapshot, or a durable database, and justify. Why not put the peer lists in Redis or a database and keep the tracker stateless?

**K2. Snapshotting without `fork`.** Redis snapshots by forking and relying on copy-on-write. A JVM cannot.
- Design a periodic snapshot of 150 million entries that never stalls an announce for more than a fraction of a millisecond.
- Is the snapshot point-in-time consistent? Does it need to be?
- How do you make the file safe against a crash mid-write and against corruption?
- A node restarts from a 5-minute-old snapshot after 1 minute of downtime. Quantify how wrong its state is and how it heals.
- Why not a write-ahead log of announces instead?

**K3. Ratio accounting from cumulative counters.** Each announce carries the peer's *cumulative* uploaded and downloaded bytes for its current session.
- Why is this a gift compared with receiving deltas? Design the consumer so duplicates and out-of-order delivery are harmless.
- A client restarts and its counters reset to zero. An announce is lost. The final `stopped` announce is lost. What happens to the user's totals in each case?
- 11,000 announces/s update 5 million users' totals. How do you keep this from becoming a hot-row and deadlock problem in the database?

**K4. The producer that stopped the tracker.** Stats are published with `kafkaTemplate.send(...)` directly from the announce handler. A broker rolling restart causes announce latency to jump from microseconds to tens of seconds, then the tracker goes silent.
- Explain exactly where `send()` blocks and for how long by default.
- Why does making the call "async" by ignoring the returned future not help?
- Design the publish path so that Kafka being slow, down, or misconfigured can never delay an announce.

**K5. Lossy versus durable.** You have three kinds of stats: sampled swarm-health telemetry, periodic private announces (cumulative counters), and terminal events (`stopped`, `completed`).
- Assign each a delivery guarantee and the producer settings that implement it. Defend every "lossy" choice with what the loss costs.
- What is the worst-case ratio credit a user can lose, and under what sequence of failures?
- How do you *measure* loss on a path that is allowed to lose?

**K6. Keys, partitions and volume.** Compute the stream volumes. What do you key each stream by, and what happens if the telemetry stream is keyed by `info_hash` on the day of the 2-million-peer swarm? Why might "no key" be the right answer for one of them?

**K7. [Staff] Kafka is unavailable for an hour.** Walk through what each stream loses, what recovers by itself afterwards and why, what needs a backfill, and what you tell the private-tracker community. What would you have had to build for the answer to be "nothing is lost", and is it worth it?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Puts JDBC or a blocking Kafka send on the event loop without noticing; stores a `Peer` object per peer and proposes "a bigger heap" or "use ZGC"; wants every announce written to a database for durability |
| Senior | Explains event-loop stalls with arithmetic and kernel drop counters; packs peers into primitives and reasons about object counts; separates soft state from durable state; makes the publish path non-blocking with explicit drop accounting |
| Staff | All of the above plus: uses the announce interval and `numwant` as load-control levers and knows their lag; stateless connection ids across nodes; fuzzy snapshots with staleness quantified; recognises that cumulative counters make the stats stream self-healing and bounds the remaining loss; sizes the fleet for bandwidth and failure rather than memory; resists off-heap and durability where they buy nothing |
