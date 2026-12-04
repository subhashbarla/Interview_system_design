# 36 — Problem: Mail Storage and Sync (Yahoo)

**Self-test sheet. No answers here.** Reference guide: `36-solution-mail-storage-sync.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** attachments buffered on the heap, memory leaks in long-lived IMAP sessions, deep-offset pagination and flag-update contention on large mailboxes, delivery-pipeline retries with poison mail and search-index lag.
**Patterns under test:** Iterator / cursor pagination, Proxy.
**Owned elsewhere (apply, do not re-teach):** outbox and idempotent consumers (01), lock ordering (02, 03), poison-pill mechanics and retry topics (04), leak-diagnosis tooling (06), gap locks (07), Netty buffer leaks (08), tenant fairness (10), streaming uploads (13).

---

## 1. Business and scale context

### Problem statement

You own the **mailbox platform** of a consumer mail service: everything between "the SMTP edge has accepted a message" and "the user sees it, on every device, in the right folder, with the right flags." Three clients read the same mailbox: the web app and mobile apps through a REST API, and third-party mail clients through IMAP. Spam scoring, outbound SMTP and the compose UI are other teams' systems.

```
Internet --SMTP--> Inbound edge --> [ your platform ] --> REST API  --> web / mobile
                                         |           --> IMAP gateway --> Thunderbird, Apple Mail, Outlook
                                         +--> search index, push notifications
```

IMAP facts you are expected to know: every message in a folder has a **UID** that only ever increases and is never reused while the folder's **UIDVALIDITY** is unchanged; clients cache by UID. With CONDSTORE/QRESYNC every change bumps a per-folder **MODSEQ** so a reconnecting client can ask "what changed since X". `IDLE` keeps a connection open for push.

### Scale

| Metric | Value |
|---|---|
| Monthly / daily active users | 225 million / 100 million |
| Messages delivered to mailboxes per day (after edge spam rejection) | 1.5 billion (average 17,000/s, peak 50,000/s) |
| Average message size (attachments averaged in) | 75 KB; median 20 KB; maximum 25 MB |
| Raw message storage written per day | 1.5B x 75 KB = about 112 TB |
| Raw storage retained (40% survives spam/trash purges), 5 years | 45 TB x 365 x 5 = about 82 PB before erasure-coding overhead |
| Metadata row | about 0.5 KB |
| Metadata retained, 5 years | 1.5B x 0.5 KB x 40% = 300 GB/day -> about 550 TB before indexes and replicas |
| Flag changes (read, star, delete, move) per day | 2 billion (average 23,000/s, peak 70,000/s) |
| Message-list requests (REST) | peak 150,000/s |
| Concurrent IMAP connections at peak (most in IDLE) | 20 million |
| Mailbox size distribution | median 8,000 messages; p99 400,000; largest several million |
| Attachment downloads | peak 6,000/s |

### Functional requirements

1. Deliver each accepted message to each recipient's mailbox exactly once, applying the user's filters (folder routing).
2. List a folder newest-first, 50 at a time, with infinite scroll; show total and unread counts.
3. Read, star, move, delete; "mark all as read"; changes appear on all devices.
4. Download attachments up to 25 MB; send mail with attachments.
5. IMAP access with UID stability, CONDSTORE/QRESYNC and IDLE.
6. Full-text search across the mailbox.

### Non-functional requirements

1. **Never lose accepted mail.** Once the edge answers `250 OK`, the message must reach the mailbox or produce a bounce.
2. Message list p99 under 150 ms regardless of mailbox size or scroll depth.
3. Delivery p99 under 5 seconds from SMTP accept to visible in the inbox.
4. Search freshness p99 under 30 seconds.
5. Flag changes visible on other devices within 2 seconds.
6. Availability 99.99% for reading mail.

---

## 2. Architecture and scale pressure tests

**A1. Bodies versus metadata.** Where do raw messages live and where does metadata live? Why not one store? A newsletter is sent to 4 million of your users — how many copies of the body do you keep, and what new problem does that answer create when users delete?

**A2. Sharding.** Shard the metadata store. Hash of `user_id`, or a directory lookup from user to shard? What do you do about the user with 6 million messages and the shard that fills up? Which operations in this system ever span two users?

**A3. When to say `250 OK`.** The edge can acknowledge a message after: (a) it is in memory, (b) the raw body is durably stored, (c) the body is stored and a delivery task is durably queued, (d) it is visible in the mailbox. Which do you choose and why? What does the edge do when your platform is slow or down, and why is that cheaper for you than for almost any other system in this bank?

**A4. Single points of failure and stateful gateways.** Walk the delivery path and the read path and name every component whose failure stops mail from arriving or being read. Then: each IMAP gateway node holds 200,000 open connections. What happens on a rolling deploy, and how do you make it boring?

**A5. Consistency versus availability.** For each of these, say which you choose and what anomaly the user may see: mailbox contents and UIDs, flags, unread counts, search results, push notifications. A user marks a message read on the phone and the web list (served from a replica) still shows it bold — fix it without sending all reads to the primary.

**A6. Latency versus throughput.** Where in the delivery and indexing paths do you batch, how big, and what do you give up? Why is the search index's refresh behaviour part of this answer?

**A7. [Staff] Shard failover with asynchronous replication.** A metadata primary dies; the promoted replica is 2 seconds behind. Which messages are missing, how do you get them back, and what specifically could go wrong with IMAP UIDs after the promotion? What is the blast radius if you handle it by changing UIDVALIDITY?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Attachment download on the heap.** Production code:

```java
@GetMapping("/v1/messages/{msgId}/attachments/{partId}")
public ResponseEntity<byte[]> download(@PathVariable long msgId, @PathVariable String partId) {
    byte[] raw = blobClient.getObject(keyFor(msgId));                 // whole MIME message
    MimeMessage mime = new MimeMessage(session, new ByteArrayInputStream(raw));
    byte[] data = extractPart(mime, partId).getInputStream().readAllBytes();   // base64-decoded
    return ResponseEntity.ok().contentType(MediaType.APPLICATION_OCTET_STREAM).body(data);
}
```

Pods have an 8 GB heap. After a marketing email with "download the 20 MB brochure", pods die with `OutOfMemoryError: Java heap space` and GC logs show humongous allocations.
- Count the copies of the attachment on the heap for one request and estimate how many concurrent downloads kill a pod.
- Rewrite it to use constant memory per request. What must be known in advance so you never parse the MIME structure at download time?
- What threads does your streaming solution run on, and what bounds them?
- When should the bytes not flow through your JVM at all?

**J2. MIME parsing at delivery.** The delivery consumer parses each message to extract headers, a preview, and the attachment list. A crafted message with 10,000 nested multipart levels, and another with a 40 MB single header line, take consumers down.
- What limits and what parsing style prevent this?
- If parsing still fails, what happens to the message? (Remember non-functional requirement 1.)

**J3. Leak in long-lived IMAP sessions.** The IMAP gateway (Netty) shows old-generation growth of about 200 MB per day per node. It never reaches OOM in production only because of a weekly deploy; when a holiday freeze skips two deploys, nodes start dying. A session looks like:

```java
final class ImapSession {
    final Channel channel;
    final long userId;
    long[] seqToUid;                       // selected-folder snapshot
    final MailboxListener listener = this::onMailboxEvent;

    void select(int folderId) {
        seqToUid = mailbox.loadAllUids(userId, folderId);
        eventBus.subscribe(userId, listener);   // CopyOnWriteArrayList per user
    }
    void logout() { eventBus.unsubscribe(userId, listener); channel.close(); }
}
```

- Find at least two leaks. Which client behaviour triggers the main one, and why does the server never notice?
- What evidence in a heap dump confirms it, and which two gauges would have shown it without a dump?
- Fix it. What does the IMAP specification say about idle timeouts that constrains your fix?
- Size the per-session memory: 200,000 sessions per node, and one user who selects a folder with 3 million messages.

**J4. Slow client, fast server.** A desktop client on hotel Wi-Fi issues `UID FETCH 1:* (BODY.PEEK[])` on a 60,000-message folder. Gateway direct memory climbs until the node fails. Why, and how do you make the server produce data only as fast as the client consumes it? How does this change how you read rows from the database?

**J5. Pattern selection.** The REST list endpoint takes `?page=37&size=50`, and the IMAP `FETCH` handler loads a full `Message` object (headers, flags, and body) for every message it touches.
- Redesign listing around a cursor. What is in the cursor, why is it opaque and signed, and what do you tell the product manager who wants "jump to page 500"?
- Where does the Proxy pattern apply? Name the variants (virtual, caching, remote/protocol) you would use here and what each saves.

**J6. [Staff] Virtual threads for the IMAP gateway.** A proposal: replace the Netty gateway with a thread-per-connection server on virtual threads, "because blocking code is simpler and virtual threads are free." 20 million connections, mostly idle. Evaluate it.

---

## 4. Database, transactions, and messaging failure scenarios

**K1. Deep pagination.** The list query is:

```sql
SELECT * FROM message
WHERE user_id = ? AND folder_id = ?
ORDER BY internal_date DESC
LIMIT 50 OFFSET ?;
```

Fine for most users; 4 seconds for a user scrolling far into a 400,000-message folder, and users report duplicated or missing rows while scrolling as new mail arrives.
- Explain both problems.
- Give the schema, the primary key, and the exact keyset query — including the tie-breaker — for arrival order and for date order. Why does the choice between a clustered-primary-key engine and a heap-table engine matter for this workload?
- How do you serve the total and unread counts shown next to each folder?

**K2. Unread filter and index cost.** "Show unread only" must be as fast as the plain list. Design the index. What does that index cost on every read/unread toggle, and how would you serve "sort by sender" or "sort by size"?

**K3. Mark all as read.** A user with 80,000 unread messages taps "mark all as read". The implementation is one statement:

```sql
UPDATE message SET flags = flags | 1 WHERE user_id = ? AND folder_id = ? AND (flags & 1) = 0;
```

While it runs, new mail for that user stops arriving, delivery consumers log lock-wait timeouts, consumer lag grows for unrelated users on the same partitions, and replicas of that shard fall 40 seconds behind.
- Explain each symptom.
- Redesign the operation. Give a chunked version and an O(1) alternative, with the trade-offs of each.

**K4. Concurrent flag updates and lock order.** Phone and laptop both change flags on overlapping messages while mail is being delivered to the same folder.
- How do you guarantee no flag change is lost without read-modify-write of the whole flag set?
- Delivery and flag updates deadlock a few times an hour on busy mailboxes. Why, and what is the rule that removes it?
- Every change must bump the folder's MODSEQ. What does that make the folder row, and how do you keep it from becoming the bottleneck?
- How does IMAP's `UNCHANGEDSINCE` map onto a concept from topic 01?

**K5. Exactly-once delivery and counters.** The delivery consumer is at-least-once. Show how a redelivered task cannot create a second copy of a message, how the UID is assigned, and where quota is enforced. Unread counters are occasionally wrong by a few — list the ways counters drift and how you repair them.

**K6. Retries and poison mail.** Classify what can go wrong delivering one message to one mailbox and say what each class does: retry, reroute, quarantine, or bounce.
- One recipient's shard is down for 10 minutes. What happens to other recipients on the same partition, and why is reordering through retry topics harmless here?
- A message makes the parser throw every time. Another makes the JVM die (OOM or stack overflow) every time. Why is the second much worse for a Kafka consumer, and how do you stop the crash loop?
- Why must a quarantined message never simply disappear, and why should you avoid generating bounces after acceptance where you can?

**K7. Search-index lag.** A user imports 2 million messages from another provider through IMAP `APPEND`. For the next 40 minutes, other users report that mail they can see in their inbox does not appear in search.
- Why are unrelated users affected?
- Fix it at three levels: pipeline design, capacity, and user experience while the index is behind.
- Index updates for one message arrive out of order (a delete before the original index request, an old flag state after a new one). How do you make that harmless?
- Should flags be in the search index at all?

**K8. [Staff] IMAP resynchronisation.** A client reconnects after three days with `(UIDVALIDITY, HIGHESTMODSEQ)` it cached.
- What must the server have kept to answer with only the changes, including deletions?
- How long do you keep it, and what happens when a client is older than that?
- Which two indexes make this cheap?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Stores bodies in the relational database; paginates with OFFSET; streams nothing; "mark all read" as one UPDATE; treats search as synchronous with delivery; drops mail that fails to parse |
| Senior | Blob/metadata split with a content-addressed body; keyset pagination with a correct tie-breaker and maintained counters; streaming download with bounded memory; folder row as the mailbox mutex with consistent lock order; idempotent delivery; chunked bulk flag updates; idle timeouts and listener cleanup on the gateway |
| Staff | All of the above plus: the SMTP sender as the backpressure and retry mechanism; UID safety across asynchronous failover without bumping UIDVALIDITY; gateway connection draining and reconnect-storm control; bulk versus interactive lanes for indexing with a per-user freshness watermark; tombstone retention for QRESYNC; crash-loop-proof handling of poison mail |
