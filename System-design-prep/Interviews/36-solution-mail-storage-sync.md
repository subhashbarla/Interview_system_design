# 36 — Solution: Mail Storage and Sync (Yahoo)

Staff-level reference guide for `36-problem-mail-storage-sync.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Raw messages are immutable blobs in an object store, written by streaming and addressed by content hash. Mailbox metadata lives in a relational store sharded by user, with the primary key `(user_id, folder_id, uid)` so a folder is one contiguous key range. The folder row is the mailbox mutex: every delivery and every flag change locks it first, allocates the next UID or MODSEQ, and commits in a few milliseconds. Listing is keyset pagination over that key; counts are maintained, not computed. Delivery is an idempotent Kafka consumer; search indexing, push and IMAP notifications hang off an outbox stream and are allowed to lag. No attachment is ever held whole on the heap, and no IMAP session outlives its connection.

Code and SQL below were not compiled or run; treat them as reference sketches.

---

## 1. High-level design

```
 Internet MTAs                         Web / mobile            IMAP clients
      | SMTP                               | HTTPS                  | IMAPS (IDLE)
      v                                    v                        v
+-------------+                   +----------------+        +-----------------+
| Inbound edge|                   | Mail API       |        | IMAP gateway    |
| (other team)|                   | Spring Boot    |        | Netty, stateful |
| spam, virus |                   | stateless      |        | 200k conns/node |
+------+------+                   +---+--------+---+        +---+---------+---+
       | 1. stream raw MIME           |        |                |         |
       v                              |        | range reads    |         | subscribe
+--------------+ <--------------------|--------+----------------+         v
| Blob store   |                      |                          +----------------+
| content-     |                      v                          | Notification   |
| addressed    |            +-------------------+                | fan-out (Redis |
+--------------+            | Mailbox service   |<---------------| pub/sub by     |
       ^ 2. produce         | (library + gRPC)  |                | user)          |
       | acks=all           +---------+---------+                +-------^--------+
+------+-------+                      |                                  |
| Kafka        |   3. consume         v                                  |
| mail.accepted+-------------> +-------------------------------+         |
| key=user_id  |  Delivery     | MySQL 8 (InnoDB), 512 clusters|         |
+--------------+  workers      | 4,096 logical shards by user  |         |
   | retry tiers,              | folder / message / expunged / |         |
   | mail.quarantine           | delivery_dedup / outbox       |         |
   v                           +---------------+---------------+         |
 Operators                                     | CDC (outbox, topic 01)  |
                                               v                         |
                                 +---------------------------+           |
                                 | Kafka mailbox.events      +-----------+
                                 | key=user_id               |
                                 +------+-------------+------+
                                        |             |
                              interactive lane     bulk lane
                                        v             v
                                 +---------------------------+     +-----------+
                                 | Search indexers           +---->| Search    |
                                 | (versioned by modseq)     |     | cluster   |
                                 +---------------------------+     +-----------+
                                        |
                                        v
                                   Push notifier
```

User directory (user -> logical shard, quota tier, region) is a small replicated store cached in every service.

### Write flow: delivery

1. The edge streams the raw message to the blob store while hashing it (SHA-256); the hash is the key. No full copy in memory.
2. The edge produces one `mail.accepted` record per local recipient (about 1 KB: blob key, size, envelope, spam verdict, `deliveryId`) with `acks=all`, then answers `250 OK`. If either step fails it answers `451` and the sending server retries later.
3. A delivery worker consumes the record, streams the first kilobytes of the blob through a bounded MIME parser to get headers, preview and body structure, evaluates the user's filters to pick a folder.
4. One transaction on the user's shard (3–5 ms): dedup insert, lock the folder row, take `uid_next` and `highest_modseq + 1`, insert the message row, update folder counters, insert an outbox row.
5. CDC publishes `MessageAdded` to `mailbox.events`. The notification fan-out wakes IDLE sessions and open web sockets; the indexer adds the document; the push notifier fires.

### Write flow: flag change

1. `POST /v1/folders/{id}/flags` or IMAP `STORE`.
2. One transaction: lock folder row, `modseq = highest_modseq + 1`, point-update the message rows by primary key with a bitwise set or clear, adjust `unseen_count` by the number of rows that actually changed, write the outbox row.
3. Other devices learn through `mailbox.events` and fetch "changes since modseq".

### Read flow

1. List: keyset query on the user's shard (replica when the client's last known MODSEQ has replicated, primary otherwise). Counts come from the folder row.
2. Body or attachment: metadata gives the blob key and the byte range of the part; the API streams that range from the blob store through a decoder to the socket.
3. Search: query the search cluster routed by `user_id`; merge with a small database query for messages newer than the user's index watermark (K7).

---

## 2. Low-level design

### API contracts

```
GET  /v1/folders/{folderId}/messages?limit=50&cursor=<opaque>&filter=unread&sort=arrival|date
200: { "items": [ { "msgId": "...", "uid": 81233, "flags": ["seen"], "from": "...", "subject": "...",
                    "preview": "...", "date": "...", "hasAttachment": true } ],
       "nextCursor": "<opaque or null>", "folder": { "total": 412883, "unseen": 97, "modseq": 99120331 } }

POST /v1/folders/{folderId}/flags
Body: { "uids": [81233, 81230], "add": ["seen"], "remove": [], "unchangedSince": 99120300 }   # optional guard
200:  { "modseq": 99120332, "modified": [81233], "conflicts": [] }

POST /v1/folders/{folderId}/mark-all-seen        -> 202 { "operationId": "..." }   # chunked in background
GET  /v1/folders/{folderId}/changes?since=<modseq>
200:  { "changed": [ {uid, flags, modseq} ], "vanished": [uids], "modseq": ..., "resyncRequired": false }

GET  /v1/messages/{msgId}/attachments/{partId}   -> streamed; supports Range
GET  /v1/search?q=...&cursor=...
```

`mail.accepted` record (key = recipient `user_id`):

```json
{ "deliveryId": "b64(16 bytes: hash(queueId, recipient))", "userId": 91, "blobKey": "sha256:...",
  "sizeBytes": 183422, "envelopeFrom": "a@x.org", "receivedAt": "...", "spamVerdict": "HAM", "attempt": 0 }
```

### Schemas (MySQL 8, InnoDB, per logical shard)

```sql
CREATE TABLE folder (
    user_id         BIGINT          NOT NULL,
    folder_id       INT             NOT NULL,
    name            VARCHAR(255)    NOT NULL,
    uid_validity    INT UNSIGNED    NOT NULL,
    uid_next        INT UNSIGNED    NOT NULL DEFAULT 1,       -- IMAP UIDs are 32-bit
    highest_modseq  BIGINT UNSIGNED NOT NULL DEFAULT 1,
    total_count     INT UNSIGNED    NOT NULL DEFAULT 0,
    unseen_count    INT UNSIGNED    NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, folder_id),
    UNIQUE KEY uq_folder_name (user_id, name)
);

CREATE TABLE message (
    user_id        BIGINT          NOT NULL,
    folder_id      INT             NOT NULL,
    uid            INT UNSIGNED    NOT NULL,
    msg_id         BIGINT          NOT NULL,                  -- stable across moves; API identity
    modseq         BIGINT UNSIGNED NOT NULL,
    flags          SMALLINT UNSIGNED NOT NULL DEFAULT 0,      -- bit0 seen, 1 flagged, 2 answered, 3 draft, 4 deleted
    seen           TINYINT AS (flags & 1) VIRTUAL,
    internal_date  DATETIME(3)     NOT NULL,
    size_bytes     INT UNSIGNED    NOT NULL,
    from_addr      VARCHAR(320),
    subject        VARCHAR(255),
    preview        VARCHAR(200),
    has_attachment TINYINT(1)      NOT NULL DEFAULT 0,
    thread_id      BIGINT,
    blob_key       BINARY(32)      NOT NULL,
    structure_ref  BINARY(32),                                -- parsed body structure (part offsets), stored as a small blob
    PRIMARY KEY (user_id, folder_id, uid),                    -- clustered: a folder is one contiguous range
    UNIQUE KEY uq_msg (user_id, msg_id),
    KEY ix_date   (user_id, folder_id, internal_date, uid),   -- "sort by date" view
    KEY ix_unseen (user_id, folder_id, seen, uid),            -- unread-only view
    KEY ix_modseq (user_id, folder_id, modseq)                -- "changes since" for sync
);

-- Tombstones so QRESYNC can report deletions. Purged after 30 days.
CREATE TABLE expunged (
    user_id BIGINT NOT NULL, folder_id INT NOT NULL,
    modseq  BIGINT UNSIGNED NOT NULL, uid INT UNSIGNED NOT NULL,
    expunged_at DATETIME NOT NULL,
    PRIMARY KEY (user_id, folder_id, modseq, uid)
);

-- Delivery idempotency. Purged after the Kafka retention window plus margin.
CREATE TABLE delivery_dedup (
    user_id BIGINT NOT NULL, delivery_id BINARY(16) NOT NULL,
    msg_id BIGINT NOT NULL, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, delivery_id)
);

CREATE TABLE mailbox_user (
    user_id BIGINT PRIMARY KEY, quota_bytes BIGINT NOT NULL, used_bytes BIGINT NOT NULL DEFAULT 0
);
-- plus the outbox table from topic 01
```

### Key classes: cursor (Iterator) and Proxy

```java
/** Opaque position in a sorted listing. Encoded as base64url(JSON) + HMAC; clients never parse it. */
public record ListCursor(Sort sort, int folderId, String filter, Long lastDateMillis, long lastUid) {
    public enum Sort { ARRIVAL, DATE }
}

public record MessagePage(List<MessageSummary> items, ListCursor next) {}

public interface MessageLister {
    /** Returns up to limit items strictly after the cursor; next == null when exhausted. */
    MessagePage page(long userId, int folderId, ListCursor after, int limit);
}

/** Server-side iterator used by IMAP FETCH and exports: pulls keyset chunks on demand, never the whole folder. */
public final class UidRangeIterator implements Iterator<List<MessageSummary>> {
    private final MessageStore store; private final long userId; private final int folderId;
    private long fromUidExclusive; private final long toUidInclusive; private final int chunk;
    private List<MessageSummary> next;

    public UidRangeIterator(MessageStore store, long userId, int folderId, long from, long to, int chunk) {
        this.store = store; this.userId = userId; this.folderId = folderId;
        this.fromUidExclusive = from - 1; this.toUidInclusive = to; this.chunk = chunk;
    }
    @Override public boolean hasNext() {
        if (next == null) {
            next = store.ascending(userId, folderId, fromUidExclusive, toUidInclusive, chunk);   // one short query
            if (!next.isEmpty()) fromUidExclusive = next.getLast().uid();
        }
        return !next.isEmpty();
    }
    @Override public List<MessageSummary> next() {
        if (!hasNext()) throw new NoSuchElementException();
        List<MessageSummary> out = next; next = null; return out;
    }
}

/** Proxy (virtual): looks like a message body, touches the blob store only for the bytes asked for. */
public interface MessageBody {
    BodyStructure structure();                       // from metadata, no blob read
    InputStream openPart(String partId);             // range read of one MIME part, still transfer-encoded
    InputStream openRaw(long offset, long length);
}

final class LazyBlobBody implements MessageBody {
    private final BlobStore blobs; private final byte[] blobKey; private final Supplier<BodyStructure> structure;
    LazyBlobBody(BlobStore blobs, byte[] blobKey, Supplier<BodyStructure> structure) {
        this.blobs = blobs; this.blobKey = blobKey; this.structure = structure;
    }
    @Override public BodyStructure structure() { return structure.get(); }
    @Override public InputStream openPart(String partId) {
        PartRef p = structure().part(partId);
        return blobs.openRange(blobKey, p.offset(), p.encodedLength());
    }
    @Override public InputStream openRaw(long offset, long length) { return blobs.openRange(blobKey, offset, length); }
}

/** Proxy (caching): same interface as the blob store; small hot ranges (headers, structure) served from a local cache. */
final class CachingBlobStore implements BlobStore { /* delegate + bounded, weighted cache keyed by (key, range) */ }
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Raw messages | Object store, content-addressed, erasure-coded | 82 PB of immutable data; range reads; one copy of a body sent to millions | **In the relational store**: bloats buffer pool, backups and replication with bytes that are never queried. **One file per message on local disks**: operational burden of rebalancing and repair that object stores already solve |
| Metadata | MySQL 8 / InnoDB, 4,096 logical shards on about 512 clusters, sharded by user through a directory | Per-mailbox transactions (UID and MODSEQ allocation, counters) and a **clustered primary key**: a folder's rows are physically adjacent, so listing 50 messages reads a few pages | **PostgreSQL**: equally correct transactionally, but heap tables do not keep a folder's rows together, so a page of 50 is up to 50 random heap reads unless you maintain clustering yourself. **Cassandra / wide-column**: excellent locality and scale and a defensible choice; rejected here because strictly increasing UIDs, MODSEQ, conditional flag updates and exact counters need per-mailbox serialisation, which means lightweight transactions on the hot path or an external lock. Say this trade-off out loud; large providers have gone both ways |
| Delivery queue | Kafka, key = recipient `user_id`, pointer-sized records | Durable buffer between the edge and mailboxes; replay after a shard failover (A7) | **Database job table**: fine at small scale (topic 17), not at 50,000/s across 512 clusters. **Passing bodies through Kafka**: 25 MB records; the blob is already durable |
| Events to index, push, IMAP | Outbox + CDC to `mailbox.events` (topic 01) | Event exists if and only if the mailbox change committed | Dual write from the delivery worker |
| Search | Elasticsearch/OpenSearch-style cluster, routed by `user_id`, external versioning | Full-text search without burdening the mailbox store | **MySQL full-text**: competes with the transactional workload, per-shard only. **Synchronous indexing in the delivery transaction**: couples delivery latency and availability to search |
| IMAP gateway | Netty, event-loop, stateful | 200,000 mostly idle connections per node at tens of KB each | Thread-per-connection on platform threads; virtual threads considered in J6 |
| Cross-node notifications | Redis pub/sub channel per user (lossy by design) | Wake the right gateway node cheaply | A Kafka consumer per gateway reading everything: each node would filter out 99% of traffic. Loss is tolerable because clients resync by MODSEQ |
| MIME parsing | Streaming, event-based parser (for example Apache James Mime4j) with hard limits | Bounded memory regardless of message size | Building a full in-memory `MimeMessage` tree |

---

## 4. Production code and configuration

### 4.1 Delivery transaction: idempotent, folder row as the mutex

```java
@Component
class MailboxWriter {
    private final JdbcClient jdbc;       // routed to the user's shard by the caller's context
    private final OutboxWriter outbox;

    @Transactional(timeout = 3)
    public DeliveryResult deliver(DeliveryTask t, ParsedSummary s, int folderId, long msgId) {
        // 1. Idempotency. A concurrent duplicate blocks on the primary key, then is ignored (0 rows).
        int fresh = jdbc.sql("""
                INSERT IGNORE INTO delivery_dedup (user_id, delivery_id, msg_id) VALUES (?, ?, ?)
                """).params(t.userId(), t.deliveryId(), msgId).update();
        if (fresh == 0) return DeliveryResult.DUPLICATE;

        // 2. Mailbox mutex. Every writer to this folder takes this lock first (K4).
        FolderHead h = jdbc.sql("""
                SELECT uid_next, highest_modseq FROM folder
                WHERE user_id = ? AND folder_id = ? FOR UPDATE
                """).params(t.userId(), folderId).query(FolderHead.class).single();

        // 3. Quota: conditional update; 0 rows means over quota.
        int withinQuota = jdbc.sql("""
                UPDATE mailbox_user SET used_bytes = used_bytes + ?
                WHERE user_id = ? AND used_bytes + ? <= quota_bytes
                """).params(t.sizeBytes(), t.userId(), t.sizeBytes()).update();
        if (withinQuota == 0) throw new OverQuotaException(t.userId());   // rolls back the dedup row too

        long uid = h.uidNext();
        long modseq = h.highestModseq() + 1;

        jdbc.sql("""
                INSERT INTO message (user_id, folder_id, uid, msg_id, modseq, flags, internal_date, size_bytes,
                                     from_addr, subject, preview, has_attachment, thread_id, blob_key, structure_ref)
                VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """).params(t.userId(), folderId, uid, msgId, modseq, t.receivedAt(), t.sizeBytes(),
                            s.from(), s.subject(), s.preview(), s.hasAttachment(), s.threadId(),
                            t.blobKey(), s.structureRef()).update();

        jdbc.sql("""
                UPDATE folder SET uid_next = ?, highest_modseq = ?,
                                  total_count = total_count + 1, unseen_count = unseen_count + 1
                WHERE user_id = ? AND folder_id = ?
                """).params(uid + 1, modseq, t.userId(), folderId).update();

        outbox.append("mailbox", t.userId(), modseq, MailboxEvent.added(t.userId(), folderId, uid, msgId, modseq));
        return DeliveryResult.delivered(uid);
    }
}
```

`INSERT IGNORE` also downgrades some unrelated errors to warnings; if that worries you, use a plain insert and catch the duplicate-key exception outside the transaction instead.

### 4.2 Keyset listing and the cursor

```java
@Repository
class MessageListQueries {
    private final JdbcClient jdbc;

    /** Arrival order: the primary key itself. Reads limit+1 adjacent clustered rows. */
    List<MessageSummary> byArrival(long userId, int folderId, long beforeUid, int limitPlusOne) {
        return jdbc.sql("""
                SELECT uid, msg_id, flags, internal_date, from_addr, subject, preview, has_attachment
                FROM message
                WHERE user_id = ? AND folder_id = ? AND uid < ?
                ORDER BY uid DESC
                LIMIT ?
                """).params(userId, folderId, beforeUid, limitPlusOne).query(MessageSummary.class).list();
    }

    /** Date order with uid as tie-breaker. The redundant "internal_date <= ?" bounds the index range scan. */
    List<MessageSummary> byDate(long userId, int folderId, Timestamp lastDate, long lastUid, int limitPlusOne) {
        return jdbc.sql("""
                SELECT uid, msg_id, flags, internal_date, from_addr, subject, preview, has_attachment
                FROM message FORCE INDEX (ix_date)
                WHERE user_id = ? AND folder_id = ?
                  AND internal_date <= ?
                  AND (internal_date < ? OR uid < ?)
                ORDER BY internal_date DESC, uid DESC
                LIMIT ?
                """).params(userId, folderId, lastDate, lastDate, lastUid, limitPlusOne)
                .query(MessageSummary.class).list();
    }
}

@Service
class KeysetMessageLister implements MessageLister {
    private final MessageListQueries q;

    @Override
    public MessagePage page(long userId, int folderId, ListCursor after, int limit) {
        long beforeUid = after == null ? Long.MAX_VALUE : after.lastUid();
        List<MessageSummary> rows = q.byArrival(userId, folderId, beforeUid, limit + 1);   // +1 answers "is there more?"
        boolean more = rows.size() > limit;
        List<MessageSummary> items = more ? rows.subList(0, limit) : rows;
        ListCursor next = more
                ? new ListCursor(ListCursor.Sort.ARRIVAL, folderId, null, null, items.getLast().uid())
                : null;
        return new MessagePage(items, next);
    }
}
```

The codec serialises the cursor to JSON, appends an HMAC-SHA256 over it with a server key, and base64url-encodes the result. On decode, a bad signature or a `folderId`/`filter` that does not match the request is a 400.

### 4.3 Streaming attachment download

```java
@RestController
class AttachmentController {
    private final MailboxReader mailbox;
    private final BlobStore blobs;
    private final Semaphore downloadSlots = new Semaphore(400);      // per pod; each slot is one thread + one 16 KB buffer

    @GetMapping("/v1/messages/{msgId}/attachments/{partId}")
    public ResponseEntity<StreamingResponseBody> download(@AuthenticationPrincipal MailUser user,
                                                          @PathVariable long msgId, @PathVariable String partId) {
        PartRef part = mailbox.partRef(user.id(), msgId, partId);   // from stored body structure: offset, lengths, encoding
        if (!downloadSlots.tryAcquire()) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).header(HttpHeaders.RETRY_AFTER, "2").build();
        }
        StreamingResponseBody body = out -> {
            try (InputStream encoded = blobs.openRange(part.blobKey(), part.offset(), part.encodedLength());
                 InputStream decoded = part.isBase64() ? Base64.getMimeDecoder().wrap(encoded) : encoded) {
                decoded.transferTo(out);                              // fixed-size buffer; socket write blocks if the client is slow
            } finally {
                downloadSlots.release();
            }
        };
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)      // never trust the sender's content type for rendering
                .header("X-Content-Type-Options", "nosniff")
                .header(HttpHeaders.CONTENT_DISPOSITION,
                        ContentDisposition.attachment().filename(part.filename(), StandardCharsets.UTF_8).build().toString())
                .contentLength(part.decodedLength())                  // computed once, at delivery
                .body(body);
    }
}
```

```yaml
spring:
  mvc:
    async:
      request-timeout: 300000            # ms; a stalled download cannot hold a slot forever
  task:
    execution:
      pool:
        core-size: 400                   # StreamingResponseBody runs on this executor, not on request threads
        max-size: 400
        queue-capacity: 0
  servlet:
    multipart:
      max-file-size: 25MB
      max-request-size: 30MB
      file-size-threshold: 64KB          # above this, uploaded parts spill to disk instead of the heap
```

If the semaphore is acquired but the async dispatch never starts, the slot leaks; a production version releases in an `onCompletion`/`onError` callback as well.

### 4.4 Mark all as read, chunked

```java
@Service
class MarkAllSeen {                                   // not transactional: one short transaction per chunk
    private final MarkSeenChunk chunk;
    private final FolderReader folders;

    public void run(long userId, int folderId) {
        long upTo = folders.uidNext(userId, folderId) - 1;   // mail arriving after the tap stays unread
        long after = 0;
        while (after < upTo) {
            after = chunk.apply(userId, folderId, after, upTo, 1000);
        }
    }
}

@Component
class MarkSeenChunk {
    private final JdbcClient jdbc; private final OutboxWriter outbox;

    @Transactional(timeout = 3)
    public long apply(long userId, int folderId, long afterUid, long upToUid, int size) {
        long modseq = jdbc.sql("""
                SELECT highest_modseq FROM folder WHERE user_id = ? AND folder_id = ? FOR UPDATE
                """).params(userId, folderId).query(Long.class).single() + 1;

        List<Long> uids = jdbc.sql("""
                SELECT uid FROM message
                WHERE user_id = ? AND folder_id = ? AND seen = 0 AND uid > ? AND uid <= ?
                ORDER BY uid LIMIT ?
                """).params(userId, folderId, afterUid, upToUid, size).query(Long.class).list();   // ix_unseen, non-locking read
        if (uids.isEmpty()) return upToUid;

        int changed = new NamedParameterJdbcTemplate(jdbcTemplate()).update("""
                UPDATE message SET flags = flags | 1, modseq = :modseq
                WHERE user_id = :u AND folder_id = :f AND uid IN (:uids) AND (flags & 1) = 0
                """, Map.of("modseq", modseq, "u", userId, "f", folderId, "uids", uids));          // primary-key point updates

        jdbc.sql("""
                UPDATE folder SET highest_modseq = ?, unseen_count = unseen_count - ?
                WHERE user_id = ? AND folder_id = ?
                """).params(modseq, changed, userId, folderId).update();

        outbox.append("mailbox", userId, modseq, MailboxEvent.flagsChanged(userId, folderId, uids, modseq));
        return uids.getLast();
    }
    private JdbcTemplate jdbcTemplate() { /* shard-routed template */ return null; }
}
```

### 4.5 IMAP gateway: sessions that cannot outlive their connection

```java
final class ImapChannelInitializer extends ChannelInitializer<SocketChannel> {
    @Override protected void initChannel(SocketChannel ch) {
        ch.config().setOption(ChannelOption.SO_KEEPALIVE, true);
        ch.config().setWriteBufferWaterMark(new WriteBufferWaterMark(64 * 1024, 256 * 1024));
        ch.pipeline().addLast(sslContext.newHandler(ch.alloc()),
                new IdleStateHandler(35, 0, 0, TimeUnit.MINUTES),       // reader idle; the spec's minimum autologout is 30 min
                new ImapFrameDecoder(64 * 1024),                        // max command line
                new ImapSessionHandler(sessions, mailbox));
    }
}

final class ImapSessionHandler extends ChannelInboundHandlerAdapter {
    private ImapSession session;

    @Override public void channelActive(ChannelHandlerContext ctx) {
        session = sessions.open(ctx.channel());
        ctx.channel().closeFuture().addListener(f -> session.release());   // the single cleanup path, however the channel dies
    }
    @Override public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent e && e.state() == IdleState.READER_IDLE) {
            ctx.writeAndFlush(Unpooled.copiedBuffer("* BYE Autologout; idle for too long\r\n", StandardCharsets.US_ASCII))
               .addListener(ChannelFutureListener.CLOSE);
        }
    }
    @Override public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        if (ctx.channel().isWritable()) session.resumeStreaming();          // pull the next chunk only when the socket drains
        ctx.fireChannelWritabilityChanged();
    }
    @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) { ctx.close(); }
}

final class ImapSession {
    private final SubscriptionRegistry registry;           // Map<userId, Set<channelId>> — ids, not listener objects
    private volatile UidRuns selected;                     // run-length compressed seq -> uid view
    void release() {                                       // idempotent
        registry.unsubscribe(userId, channel.id());
        selected = null;
        cancelStreaming();
    }
}
```

During `IDLE` the server also writes a small untagged response every few minutes; a write to a dead peer eventually fails and closes the channel sooner than the read-idle timer.

### 4.6 Delivery consumer error routing

```java
@Bean
DefaultErrorHandler deliveryErrorHandler(KafkaTemplate<String, byte[]> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template, (rec, ex) -> {
        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
        if (cause instanceof OverQuotaException)   return new TopicPartition("mail.bounce", -1);
        if (cause instanceof MalformedMailException) return new TopicPartition("mail.quarantine", -1);
        return new TopicPartition("mail.accepted.retry", -1);          // transient: delayed redelivery, see topic 04
    });
    var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(200L, 2L));   // 3 quick tries, then route away
    handler.addNotRetryableExceptions(OverQuotaException.class, MalformedMailException.class);
    return handler;
}
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Bodies versus metadata

Two stores, because the access patterns are opposite. Bodies are large, immutable, read rarely and by whole object or byte range: an object store with erasure coding gives 82 PB of durable storage at roughly 1.4x raw overhead. Metadata is small, mutable (flags, folder), read constantly, and needs transactions: a sharded relational store. Putting 75 KB blobs in the relational store would multiply its size by about 150 and fill buffer pools, binlogs and backups with bytes no query ever filters on.

**The newsletter:** key the blob by its content hash and the 4 million recipients all reference **one** object (single-instance storage). In practice the stored bytes differ slightly per recipient (trace headers), so you either hash the body after the per-recipient headers and store those headers in metadata, or accept deduplication only for multi-recipient deliveries within your own system.

**The new problem is deletion.** A blob may be removed only when no mailbox references it. Per-message reference counting in a shared table would be a cross-shard hot row for a 4-million-recipient message. Use deferred, mark-and-sweep collection: deletes only remove metadata; a periodic job computes the set of referenced keys and removes unreferenced blobs older than a grace period (longer than the delivery pipeline's maximum delay, so an in-flight delivery cannot reference a blob that was just swept). Topic 13 covers the race between sweep and concurrent writers.

#### A2. Sharding

Shard by `user_id`: every mailbox operation is single-user, so every transaction is single-shard. A message to 50 recipients is 50 independent deliveries. The only cross-user objects are blobs (A1) and the user directory.

Use a **directory** (user -> one of 4,096 logical shards -> physical cluster), not a bare hash:
- A hash fixes placement; a directory lets you move one user, which you need for the 6-million-message whale, for filling clusters, and for data-residency moves.
- The directory is tiny (a few bytes per user), heavily cached, and changes rarely.

Whales: 6 million rows x 0.5 KB is 3 GB, small against a 1 TB cluster, so size alone is not the problem; the load pattern is (bulk imports, IMAP clients fetching everything). Bound it with per-user rate limits and chunked operations rather than dedicated hardware. A filling cluster is handled by moving logical shards or individual users with copy, catch-up from the change stream, brief per-user write pause, directory flip.

#### A3. When to say `250 OK`

**(c): body durably stored and the delivery task durably queued** (`acks=all`, `min.insync.replicas=2`).
- (a) and (b) lose mail on a crash: a blob nobody knows about is not a delivery.
- (d) couples SMTP acceptance to the availability and latency of one mailbox shard and the filter engine. A 10-minute shard outage would stall SMTP sessions for unrelated recipients on the same connection.

When the platform is slow or down, the edge answers a temporary failure (`451`). **SMTP senders are required to queue and retry**, typically for days with backoff. That makes the sending internet a free, durable, distributed retry queue and a natural backpressure mechanism: you can refuse work at the door without losing it. Almost no other system in this bank has clients that behave this well. The caveat is that retry schedules are the sender's, so a long outage produces delays of hours and a thundering return when you come back; admit load gradually (connection and rate limits per sending IP at the edge).

Check quota and obviously invalid recipients at `RCPT TO` time, so the answer is a rejection during the SMTP dialogue rather than a bounce generated after acceptance (K6).

#### A4. Single points of failure and stateful gateways

| Component | Failure effect | Mitigation |
|---|---|---|
| Blob store | No new mail accepted (edge tempfails); bodies unreadable, lists still work | Multi-zone erasure coding; the edge can spool locally for minutes |
| Kafka `mail.accepted` | Edge tempfails; nothing lost | RF=3; senders retry |
| A metadata primary | 1/512 of users cannot receive or change flags until failover; reads continue from replicas | Semi-synchronous replica in another zone, automated promotion; delivery tasks for those users go to retry tiers |
| User directory | Nothing can be routed | Replicated store plus a local cache in every service that is good for hours; directory changes are rare |
| Delivery workers | Lag; nothing lost | Stateless, autoscaled on lag in seconds |
| CDC / `mailbox.events` | Mail arrives but no push, no IDLE wake-up, search stale | Clients poll "changes since modseq" on a slow timer as a backstop; replication-position alerts (topic 01) |
| Search cluster | Search down; mail unaffected | Degrade the search box only |
| Notification fan-out | Devices update late | Lossy by design; MODSEQ resync |
| IMAP gateway node | 200,000 clients reconnect | Below |

**Rolling deploys of stateful gateways.** Killing a node drops 200,000 connections at once. Each reconnect costs a TLS handshake, an authentication call and a `SELECT` (database read). With 100 nodes restarted in sequence, the fleet absorbs 20 million reconnects in the time the deploy takes, and clients that are dropped twice pay twice. Make it boring:
1. Mark the node draining: the load balancer stops sending new connections.
2. Close connections gradually over 10–15 minutes with jitter, sending `* BYE` so clients reconnect immediately but spread out, preferring sessions that are idle between commands.
3. Limit how many nodes drain at once, and rate-limit logins per node so a storm queues at the load balancer rather than at the auth service and database.
4. TLS session resumption makes the reconnect handshake cheap.
5. Keep session state reconstructible from `(UIDVALIDITY, MODSEQ)` so a reconnect is a small delta, not a full resync (K8).

#### A5. Consistency versus availability

| Data | Choice | Anomaly allowed |
|---|---|---|
| Mailbox contents, UIDs, MODSEQ | Consistent, per user, on the shard primary | During a shard failover that user cannot receive or modify; never a duplicate or reused UID |
| Flags | Consistent on write; reads may be slightly stale | Another device shows the old flag for a second or two |
| Counts | Maintained transactionally with the change | None in normal operation; repaired if drift is detected (K5) |
| Search | Eventually consistent | New mail missing from search for seconds; covered by the watermark merge (K7) |
| Push / IDLE wake-ups | Best effort | A missed wake-up; the client catches up on its next poll or reconnect |

**Read-your-writes from replicas.** Every write returns the folder's new `modseq`; the client sends its highest known `modseq` with each list request. The API reads from a replica only if that replica has applied at least that value (compare against the replica's applied position, or simply read the folder row from the replica and check `highest_modseq`); otherwise it goes to the primary. Only the few requests that immediately follow the user's own write pay for a primary read. A cruder version pins a user to the primary for a few seconds after any write.

#### A6. Latency versus throughput

- **Edge to Kafka:** small `linger.ms` (5 ms) and compression; records are pointer-sized, so batching is cheap and adds nothing visible against a 5-second budget.
- **Delivery workers:** process a polled batch grouped by shard, but commit **one transaction per message** (or per user when several messages for the same user are in the batch). Bigger transactions would amortise commits but hold the folder lock longer and make one bad message roll back its neighbours. With about 100 deliveries/s per cluster at peak, commit throughput is not the constraint.
- **Indexing:** bulk requests of a few thousand documents or a few megabytes. The search engine makes documents visible only on **refresh**; a 1-second refresh interval is the usual default trade-off, and raising it to 10–30 seconds during bulk imports raises indexing throughput substantially at the cost of freshness. That is why bulk traffic gets its own lane and, ideally, its own refresh policy (K7).
- **Flag fan-out:** coalesce events per user for 100–200 ms before waking devices, so "mark 300 read" is one notification.

#### A7. [Staff] Shard failover with asynchronous replication

**What is missing:** every transaction committed on the old primary in its last 2 seconds for the users of that shard: about 200 deliveries and a few hundred flag changes at peak. The edge already answered `250 OK` for those messages, so they must not be lost.

**Getting deliveries back:** the blobs and the `mail.accepted` records still exist. Re-drive the delivery topic for that shard's users from a timestamp safely before the failure (say 5 minutes). `delivery_dedup` on the new primary makes re-delivery idempotent for everything that had replicated; the lost ones are delivered now. This is the reason dedup rows must outlive the replay window, and why Kafka retention on `mail.accepted` is days, not hours. Lost flag changes cannot be recovered centrally; clients that hold newer state will see the server's older flags. That is acceptable and self-heals as users act.

**The UID hazard:** suppose the old primary had assigned UID 5001 to message A, an IMAP client fetched and cached it, and the transaction did not replicate. The new primary's `uid_next` is still 5001, so the next delivery — message B, or A itself re-delivered in a different order relative to others — gets UID 5001. The client now has the wrong content cached under a UID that IMAP promises is immutable. The same applies to MODSEQ going backwards: a client holding `HIGHESTMODSEQ` above the server's will miss changes.

**Fixes, in preference order:**
1. **Skip ahead on promotion.** As part of failover, add a safety margin to `uid_next` and `highest_modseq` for every folder on the shard (for example +10,000 UIDs, or a margin derived from maximum plausible writes during the lag bound). Gaps in UIDs are legal; reuse is not. Can be applied lazily: store a shard-level "epoch bump" that the mailbox code adds the first time it touches each folder after a failover.
2. **Semi-synchronous replication** so the loss window is empty in the common case, accepting a few milliseconds per commit. Still keep the skip-ahead, because semi-sync degrades to async under replica trouble.
3. **Bump UIDVALIDITY** only as a last resort. It tells every client of every affected folder to discard its cache and re-download: 1/512 of all users, perhaps 400,000 active mailboxes, some with hundreds of thousands of messages, all resyncing at once against a freshly promoted primary. That is a self-inflicted load incident and a visible battery and bandwidth cost to users.

### Java, Spring Boot, and concurrency

#### J1. Attachment download on the heap

**Copies for a 20 MB attachment** (about 27 MB base64-encoded inside a roughly 27 MB message):
1. `raw`: the whole message, 27 MB.
2. The `MimeMessage` built from it: parsed content held in memory, another 27 MB or so depending on the implementation.
3. `data`: the decoded attachment, 20 MB — and `readAllBytes` grows its buffer by copying, briefly holding more.
4. The response body write may copy into output buffers.

Call it 75–100 MB of transient heap per request, all in **humongous** objects on G1 (topic 01), which are allocated straight into the old generation. An 8 GB heap with normal headroom dies at around 60–80 concurrent downloads; at 6,000 downloads/s across the fleet, any pod receiving more than a few dozen per second for a multi-second transfer is over the line. A slow mobile client makes it worse: the arrays stay live for the whole transfer.

**Constant memory:** section 4.3. The request holds a 16 KB transfer buffer and the decoder's small state. What makes it possible is doing the expensive work **once, at delivery**: the parser records each part's byte offset, encoded length, transfer encoding, decoded length, filename and content type in a stored body structure. Download is then "range-read these bytes and decode", with no MIME parsing.

**Threads:** `StreamingResponseBody` is written on Spring MVC's async task executor, not the request thread; the request thread returns immediately. That executor must be bounded (section 4.3 sizes it to match the semaphore). An unbounded or default executor would move the failure from heap to threads (topic 04). A slow client blocks its worker in the socket write, which is the correct backpressure; the async request timeout bounds how long. With virtual threads enabled the per-download thread is cheap, and the semaphore becomes the only limit, so keep it.

**Not through the JVM at all:** when the stored part needs no transformation, issue a short-lived, signed URL to the object store or CDN and redirect. That only works if the attachment is addressable as its own decoded object, so for large attachments store the decoded part as a separate blob at delivery time (or lazily on first download). Keep in-JVM streaming for small parts and for anything needing on-the-fly processing. Uploads on the send path follow topic 13: stream to the blob store, never hold a `byte[]` of the file.

#### J2. MIME parsing at delivery

Use an **event-driven streaming parser** with explicit limits instead of materialising a tree: maximum header line length and total header bytes (reject or truncate beyond, say, 64 KB per line and 1 MB total), maximum nesting depth (for example 50), maximum number of parts (a few thousand), and a time budget. Read only what delivery needs: headers, structure with offsets, the first few kilobytes of the first text part for the preview. Never decode attachments at delivery. Text extraction from attachments for search is a separate, sandboxed stage with its own memory limit and timeout.

A recursive parser overflows the stack on deep nesting; a parser that buffers a header line allocates 40 MB for one line. Streaming parsers with limits turn both into a clean `MalformedMailException`.

**When parsing fails, deliver anyway.** The message was accepted; the user is entitled to it. Fall back to a degraded summary: envelope sender as `from`, subject "(unparseable message)" or the raw `Subject` header if it could be read, no preview, structure absent so the client offers "download original". Flag it for the quarantine review stream as well. Only content that is positively malicious is withheld, and that is the spam/virus system's decision, recorded and auditable, not a side effect of a parser bug.

#### J3. Leak in long-lived IMAP sessions

**Leaks:**
1. **Sessions that never end.** Cleanup happens only in `logout()`. Mobile and laptop clients routinely vanish without closing the TCP connection (network switch, sleep, NAT timeout). No FIN arrives, the server has nothing to write to an idle connection, so it never gets an error. The channel, the session, its `seqToUid` array and its listener live forever.
2. **Listener registered per `SELECT`, removed only at logout.** A client that selects folders repeatedly adds the same listener again and again; even well-behaved sessions grow the list. On abnormal close nothing is removed, and the event bus (a long-lived singleton) strongly references the listener, which references the session, which references the snapshot array.
3. Secondary: `CopyOnWriteArrayList` copies the whole array on each subscribe, and every published event iterates dead listeners, so CPU grows with the leak.

**Arithmetic:** 200,000 sessions per node with an average lifetime of a couple of hours is about 2 million session ends per day. If 0.5% end as half-open, that is 10,000 leaked sessions a day at roughly 20 KB each: 200 MB/day, matching the symptom.

**Evidence** (tooling as in topic 06): a class histogram shows `ImapSession` instance count far above the open-connection count; the dominator tree shows them retained through `EventBus -> CopyOnWriteArrayList -> lambda -> ImapSession -> long[]`. Without a dump: a gauge of live sessions next to a gauge of open channels (they diverge), and the distribution of session age (a growing population older than any plausible client).

**Fix** (section 4.5):
- One cleanup path bound to the channel's close future, so it runs for logout, error, idle timeout and shutdown alike, and is idempotent.
- A read-idle timeout that closes silent connections. The IMAP specification requires the server's autologout timer to be at least 30 minutes, and clients using `IDLE` are advised to re-issue it at least every 29 minutes, so 35 minutes of silence is safe to treat as dead.
- TCP keepalive plus a periodic untagged response during `IDLE`, so dead peers are discovered by a failed write in minutes.
- The registry stores channel ids keyed by user and is cleared on close; no listener objects that capture the session.
- Subscribe once per session, and replace (not add) on re-`SELECT`.

**Sizing.** Fixed overhead per connection (Netty channel, pipeline, TLS engine state, session object) is on the order of 10–20 KB; TLS engine buffers dominate and vary with the provider. The selected-folder view maps sequence number to UID. As a `long[]` it is 8 bytes per message: 64 KB for the median 8,000-message folder, **24 MB** for the 3-million-message folder, and a client with four connections holds four copies. Improvements: UIDs are 32-bit, so `int[]` halves it; UIDs are mostly contiguous, so run-length encoding (start, length) stores a folder with few deletions in a handful of entries. With runs, 200,000 sessions x about 15 KB is about 3 GB per node, which fits an 8 GB heap with room; without them a handful of whales can take a node down. Cap the uncompressed view size and fall back to database lookups for pathological folders.

#### J4. Slow client, fast server

Netty's `write()` never blocks. If the handler loops over 60,000 messages and writes each body, everything the socket cannot take is queued in the channel's outbound buffer, in direct memory. A client reading at 200 KB/s against a server producing at 50 MB/s means gigabytes queued for one connection. The failure is direct-memory exhaustion, which takes down every session on the node. (Reference counting mistakes are topic 08; this is correct code with no backpressure.)

**Fix:** make production pull-based.
- Set write-buffer water marks (section 4.5). When the queue passes the high mark, `channel.isWritable()` turns false; stop producing. When it drains below the low mark, `channelWritabilityChanged` fires; resume.
- Drive the response from an iterator (`UidRangeIterator` in section 2): fetch a chunk of rows by keyset, write them, and fetch the next chunk only when the channel is writable. Bodies are streamed from the blob store with the same check between chunks.
- Bound the total: a per-connection cap on outstanding bytes and a per-user cap on concurrent heavy fetches.

**Database consequence:** do not hold a streaming result set or a transaction open for the duration of a slow client's download. With MySQL's row-streaming mode the connection is unusable for anything else until the result is consumed, and a long-running consistent read holds back purge of old row versions. Short keyset queries, one per chunk, hold a connection for milliseconds each and are naturally resumable. The client may observe changes between chunks, which IMAP tolerates: flags are reported as of when they are read, and expunges are announced separately.

#### J5. Pattern selection

**Cursor (Iterator).** `page=37` forces OFFSET (K1). Replace it with an opaque continuation token:
- Contents: the sort mode, the sort-key values of the last item returned (for arrival order just `uid`; for date order `internal_date` and `uid`), plus the folder and filter the listing was started with.
- **Opaque** so clients cannot depend on its structure and you can change the sort key or storage later. **Signed** so a client cannot forge a cursor that makes the server scan from an arbitrary position or mix a cursor from one folder into another; the server validates signature and that folder and filter match the request.
- No snapshot is held server-side: the cursor is a position, not a session. Items delivered after the first page appear at the top on refresh, never as duplicates in the middle.
- The same idea, server-side, is the `UidRangeIterator` used by IMAP `FETCH` and exports.

To the product manager: nobody navigates mail by page number. Offer **jump to date** (a keyset seek on `internal_date`, same cost as any page) and search. If a scrollbar position is needed, the folder's `total_count` plus the UID range gives an approximate position without counting.

**Proxy.**
- **Virtual proxy** (`LazyBlobBody`): a `FETCH (FLAGS ENVELOPE)` or a list request should never touch the blob store. The body object exposes structure from metadata and opens byte ranges only when body bytes are actually requested. Saves a blob read on the large majority of requests.
- **Caching proxy** (`CachingBlobStore`): same interface as the blob store, caches small hot ranges (headers, text parts of recent mail) with a byte-weighted bound. Saves latency on "open the message I just received".
- **Remote / protocol proxy:** the IMAP gateway itself. It speaks IMAP to clients and the mailbox service's API to the backend, adding authentication, rate limiting and session state. It lets the mailbox store stay protocol-agnostic and lets you add JMAP or a new REST version without touching storage.
- A **protection proxy** fits attachment access: the check that this user owns this `msgId` wraps the body object, so no caller can reach a blob by key alone.

Proxy keeps the interface and controls access; contrast with Decorator, which adds behaviour, and Adapter, which changes the interface.

#### J6. [Staff] Virtual threads for the IMAP gateway

**What is true:** blocking, sequential code per connection is easier to write and debug than a state machine on an event loop, and a parked virtual thread costs kilobytes, not a megabyte of stack.

**What the proposal misses:**
- **Memory is still per connection.** A parked virtual thread keeps its stack frames on the heap as a continuation: a few KB for a shallow stack, more if it parks deep inside TLS and protocol code. At 200,000 per node that is another gigabyte or so of live heap that the garbage collector must trace, on top of the session state. With blocking sockets, each connection also needs its own read buffer waiting for data, where an event loop reads into a shared buffer only when bytes arrive. Idle connections are precisely where the event-loop model is cheapest.
- **TLS:** blocking TLS streams hold their buffers per connection for the connection's lifetime.
- **Timeouts and backpressure** do not disappear; they change shape (socket timeouts, bounded writes).
- **Pinning** (topic 06) with `synchronized` in JDK 21 libraries stalls carriers; less of an issue on newer JDKs.
- **Maturity at this connection count:** Netty at hundreds of thousands of connections per process is well trodden; a virtual-thread-per-connection server at that density is less so. Measure before betting the fleet.

**Recommendation:** hybrid. Keep Netty for connection handling, TLS, framing and idle management. Execute each **command** (which may block on JDBC and blob reads) on a virtual thread, with a per-connection serial queue so commands run in order, and a bulkhead on concurrent database work. You get straightforward blocking code where the logic is, and event-loop economics where the 20 million idle sockets are.

### Database, transactions, and messaging

#### K1. Deep pagination

**Slow:** `OFFSET n` means "produce n rows and throw them away". At offset 200,000 the engine walks 200,050 index entries and, because of `SELECT *`, fetches each row. Cost grows linearly with depth; there is no index that makes OFFSET cheap. If no index matches `ORDER BY internal_date`, it also sorts the whole folder each time.

**Duplicates and gaps:** the result is positional. Between page 1 and page 2, three new messages arrive at the top; every existing row shifts down three places, so page 2 starts with the last three rows of page 1. A deletion shifts rows up and one is skipped. A non-unique sort key (`internal_date` alone) makes the order of ties arbitrary and different between executions.

**Schema and queries:** section 2 and section 4.2.
- Primary key `(user_id, folder_id, uid)`. Arrival-order listing is `uid < :last ORDER BY uid DESC LIMIT 51`: a seek and a backward scan of 51 adjacent clustered rows, the same cost at any depth.
- Date order needs `ix_date (user_id, folder_id, internal_date, uid)` and the predicate "strictly before (date, uid)". Arrival order and date order differ: a message moved into a folder gets a new, high UID but keeps its old date. `uid` is the tie-breaker because it is unique within the folder; without it, messages sharing a timestamp would be skipped or repeated at page boundaries.
- Write the row comparison in expanded form with a redundant bound (`internal_date <= ? AND (internal_date < ? OR uid < ?)`), because MySQL does not reliably turn a row-constructor inequality or a bare `OR` into a tight index range. Check with `EXPLAIN`; on PostgreSQL `(internal_date, uid) < (?, ?)` is handled natively.
- Select only the list columns.

**Clustered versus heap.** In InnoDB the table **is** the primary-key B-tree, so a folder's rows are stored together in UID order and 50 consecutive messages sit on a few pages. In a heap-table engine such as PostgreSQL, rows are stored where there was free space at insert time; a user's mail is interleaved with every other user's on the shard, and a page of 50 is up to 50 random page reads after the index scan. For a workload that is overwhelmingly "read a contiguous slice of one folder", that physical locality is the main reason for the engine choice. Costs: secondary-index lookups go through the primary key (the date view pays a second B-tree descent per row), and wide primary keys are repeated in every secondary index.

**Counts:** `total_count` and `unseen_count` on the folder row, updated in the same transaction as the change (sections 4.1, 4.4). `COUNT(*)` over a 400,000-row range on every folder-list render is the OFFSET problem again.

#### K2. Unread filter and index cost

`ix_unseen (user_id, folder_id, seen, uid)`, where `seen` is a generated column from the flags bitmask. The unread list is then `seen = 0 AND uid < :last ORDER BY uid DESC LIMIT 51`: a tight range in that index, then primary-key lookups for the rows. MySQL has no partial indexes, so read messages are indexed too; PostgreSQL would use `WHERE NOT seen` and index only the small unread set.

**Cost:** every read/unread toggle changes an indexed column, which is a delete and insert in `ix_unseen` on top of the row update, plus the `modseq` change touching `ix_modseq`. Flag changes are the most frequent write (2 billion a day), so this index is paid for on the hottest write path. It is worth it because "unread" is a first-class view; it would not be worth it for every flag. Starred can share the approach only if the product needs a fast starred view; otherwise filter in the search engine.

**Sort by sender or size:** do not add an index per sort order to the transactional store; each one taxes every delivery. Serve alternative sorts from the search cluster (which already holds these fields and sorts by any of them), accepting its staleness, or restrict them to folders below a size where an in-memory sort of the folder's summaries is acceptable.

#### K3. Mark all as read

**Symptoms explained:**
- **New mail stops arriving for that user.** The statement locks every row it scans. At InnoDB's default `REPEATABLE READ`, a range-scanning `UPDATE` takes next-key locks, including the gap after the last row of the folder's range, which is exactly where the next UID would be inserted (gap locking is covered in topic 07). If the implementation also updates the folder's counters in the same transaction, it holds the folder row too. Either way the delivery transaction waits.
- **Lock-wait timeouts in delivery consumers.** The delivery transaction waits up to `innodb_lock_wait_timeout` (50 seconds by default) and fails.
- **Lag for unrelated users.** The delivery consumer handles a partition serially. While it waits tens of seconds on this user's lock, every other user's mail on that partition waits behind it: head-of-line blocking.
- **Replica lag.** An 80,000-row transaction is written to the binlog as one event group at commit and applied on each replica as one unit; nothing behind it on the same applier can proceed until it finishes. It also produces a large undo volume on the primary.

**Chunked version** (section 4.4):
- Fix the scope at the start (`uid <= uid_next - 1` as of the tap), so mail arriving during the operation stays unread.
- Each chunk: lock the folder row, read up to 1,000 unread UIDs through `ix_unseen` with a plain consistent read, update them by primary key (record locks only, no range or gap locks), adjust the counter by the affected-row count, write one outbox event, commit. Each transaction lasts a few milliseconds; deliveries interleave between chunks.
- 80 chunks, well under a second in total if unthrottled; add a small pause when the shard is busy.
- Resumable: the cursor is the last UID processed. Idempotent: `(flags & 1) = 0` in the update means re-running a chunk changes nothing.
- The UI updates optimistically; the endpoint returns 202.

**O(1) alternative: a watermark.** Store `seen_through_uid` on the folder row; a message counts as read if its flag is set **or** its UID is at or below the watermark. "Mark all as read" is one row update. Trade-offs:
- "Mark as unread" on an old message needs an exception mechanism: an explicit unread-override bit that wins over the watermark.
- Every reader of flags (list, IMAP `FETCH FLAGS`, search, `ix_unseen`) must apply the rule; the index no longer reflects truth by itself, so the unread view becomes "uid > watermark and not seen, plus overrides".
- MODSEQ semantics: all affected messages logically changed; clients doing CONDSTORE sync must be told, which means either still touching the rows or teaching the sync endpoint the watermark.

Choose chunked. It is simple, every other code path is unchanged, and 80,000 rows in a second is fine. Mention the watermark to show you know the option, and that its complexity is justified only if bulk operations on multi-million-message folders are common.

#### K4. Concurrent flag updates and lock order

**No lost flags:** express changes as **operations**, not states: `flags = flags | :bits` to add, `flags = flags & ~:bits` to remove, executed in SQL. Two devices setting different flags on the same message both take effect regardless of order; the same flag set twice is idempotent. The failure to avoid is reading flags into the application, modifying the set, and writing the whole value back, which is a classic lost update (topic 03).

**The deadlock:** delivery locks the folder row, then inserts a message. A naive flag update locks message rows first (the `UPDATE`), then the folder row (counter and MODSEQ). Two flag updates over overlapping UID sets in different orders also conflict. That is a lock-order inversion (topics 02 and 03). **Rule: every writer takes the folder row first** with `SELECT ... FOR UPDATE`. The folder row becomes the mailbox's mutex; after that, message-row lock order is irrelevant because only one writer per folder is inside at a time. Operations touching two folders (a move) lock both folder rows in ascending `folder_id` order.

**The folder row as a serialisation point:** UID and MODSEQ allocation require a total order per folder, so some single point of serialisation is unavoidable. Keep it cheap:
- The critical section contains only local SQL: no blob reads, no parsing, no remote calls (the lesson of topic 01). Parsing and filter evaluation happen before the transaction.
- One transaction per client request: an IMAP `STORE` over 500 UIDs is one lock acquisition, one MODSEQ.
- Chunk anything large (K3).
- At a few milliseconds per transaction, one folder supports a few hundred writes per second; a mailbox that needs more is an abuse case to rate-limit, not a design target.

**`UNCHANGEDSINCE`** is optimistic locking (topic 01): the client says "apply this change only to messages whose MODSEQ is not greater than X". The server adds `AND modseq <= :x` to the update, and reports the UIDs that failed the check so the client can refetch and decide. MODSEQ plays the role of the version column.

#### K5. Exactly-once delivery and counters

**Idempotency:** `deliveryId` is derived deterministically from the edge's queue id and the recipient, so every redelivery of the same task carries the same value. The first statement of the delivery transaction inserts it into `delivery_dedup`; a duplicate inserts zero rows and the worker acknowledges the record without doing anything. Because the dedup row, the message row and the outbox row commit together, a crash at any point leaves either all or none (the same structure as topic 01's consumer). A concurrent duplicate (two workers during a rebalance) blocks on the primary key until the first commits, then sees the duplicate.

**UID assignment** happens inside the transaction, under the folder lock: read `uid_next`, use it, write `uid_next + 1`. UIDs therefore reflect commit order, are strictly increasing, and a rolled-back delivery consumes nothing. Never allocate UIDs outside the transaction or from a cache.

**Quota:** approximately at the edge (`RCPT TO` consults a cached usage figure and rejects obviously full mailboxes during the SMTP dialogue), exactly in the delivery transaction with a conditional update. Over quota at delivery time is a permanent failure and produces a bounce; the edge check keeps that rare.

**How counters drift:**
- A code path that changes rows without adjusting counters (an admin script, a new feature, a bulk purge of the spam folder).
- Adjusting by the requested count instead of the **affected** count: marking 10 messages read when 3 already were must subtract 7.
- Moves that update only one folder's counters.
- Restores or shard moves that copy rows but not counter state at the same instant.
- Bugs in flag semantics (a message both deleted and unseen: is it counted?).

**Repair:** counters are a cache of a countable truth. A background job recomputes `COUNT(*)` and the unseen count per folder from the indexes on a replica, compares with the stored values at the same MODSEQ, and corrects under the folder lock if the folder has not changed since (compare `highest_modseq`). Run it continuously at low priority and on demand when a client reports a mismatch. Alert on the drift rate: a non-zero rate means a code path is wrong.

#### K6. Retries and poison mail

| Class | Examples | Action |
|---|---|---|
| Transient, infrastructure | Shard primary failing over, lock-wait timeout, blob store timeout | Retry: a few immediate attempts, then delayed retry tiers (seconds, minutes, an hour), for up to the replay window |
| Transient, per-user | Mailbox locked by a migration, user being moved between shards | Same retry tiers; the directory tells the worker when the user is back |
| Permanent, per-user | Over quota, account deleted since acceptance | Bounce (delivery status notification) to the envelope sender, subject to the rules below |
| Permanent, per-message, parseable failure | Malformed MIME | Deliver degraded (J2); never drop |
| Poison | Crashes the worker | Quarantine after a bounded number of attempts; alert |
| Duplicate | Redelivery | Acknowledge, no action |

**One shard down for 10 minutes.** Records for its users fail; if the worker retried in place, the whole partition (thousands of users on healthy shards) would stall behind them. Route failed records to delayed retry topics and continue (mechanics in topic 04). **Reordering is harmless** because nothing depends on the order of `mail.accepted` records: the UID is assigned at commit time, each message is an independent insert, and the user's view is ordered by UID or date, not by Kafka offset. This is unlike topic 01's trip events, where order carried meaning. A circuit breaker per shard avoids hammering a shard that is known to be down: its records go straight to the first retry tier.

**Exception versus dead JVM.** An exception is caught by the error handler, which counts attempts and routes the record away. An `OutOfMemoryError` or `StackOverflowError` deep in a parser, or a container kill, takes the process down **before** anything is recorded: the offset is not committed, the pod restarts, the group rebalances, the next owner fetches the same record and dies. The partition is stuck and the crash loop spreads rebalances across the group (topic 01). Defences:
- Prevent it: the bounded streaming parser of J2, a hard size limit, and parsing in a context whose failure is catchable.
- Detect it without relying on the dying process: before processing, write an attempt marker keyed by `(topic, partition, offset)` or `deliveryId` to a small external store (or an `attempt` header on re-publish). On start, a worker that sees an in-flight marker with N previous attempts skips the record straight to quarantine.
- Alert on consumer restarts correlated with a non-advancing offset.

**Quarantine is not a bin.** Non-functional requirement 1 says accepted mail is delivered or bounced. Quarantined records keep the blob, are counted and aged on a dashboard, and are re-driven after the parser fix; the degraded-delivery path means the user usually already has the message in raw form. A quarantine with messages older than a day is an incident.

**Bounces after acceptance** are sent to the envelope sender, which for spam and forged mail is an innocent third party (backscatter). Too many and your outbound reputation suffers. So reject at SMTP time whenever the answer is knowable then (unknown user, over quota, policy), keep post-acceptance bounces for the rare race, and suppress them for mail that failed sender authentication or was classified as spam.

#### K7. Search-index lag

**Why unrelated users suffer.** The import produces 2 million `MessageAdded` events. They share `mailbox.events` partitions and indexer capacity with everyone else. The indexer processes partitions in order, so every user whose events sit behind the import's on those partitions waits; and the search cluster's indexing threads, merges and refreshes are shared by all users on those nodes, so even other partitions slow down. One user's bulk action became a shared-resource incident: a fairness failure (topic 10 covers the general pattern).

**Pipeline design:**
- **Two lanes.** Classify events at the source: interactive (normal delivery, user actions) versus bulk (IMAP `APPEND` in volume, imports, migrations, mark-all operations). Bulk events go to a separate topic with its own consumer group and a rate limit; the interactive lane's lag is unaffected. A simple classifier is a per-user token bucket: beyond N events per minute, a user's events spill into the bulk lane.
- **Per-user fairness within a lane:** cap in-flight documents per user per bulk request.
- **Separate enrichment:** attachment text extraction is slow and memory-hungry; index headers and body text first, attachments later as an update.
- Rate-limit `APPEND` itself per user at the IMAP gateway.

**Capacity:** indexer consumers scaled on lag measured in **seconds**; bulk requests sized for the cluster; a longer refresh interval on indices receiving bulk traffic; headroom so the interactive lane runs below half of capacity.

**User experience while behind:** keep a per-user **index watermark**: the highest MODSEQ (per folder, or a per-user sequence) the indexer has applied, stored cheaply (a key per user). At query time, if the watermark is behind the mailbox's current MODSEQ, run a second, bounded query against the metadata store for messages newer than the watermark (matching on sender and subject, which are in the row) and merge the results. Recent mail, which is what users search for when they notice a gap, is then always findable by its headers. If the gap is large, tell the user that results may be incomplete.

**Out-of-order updates:** use the message's MODSEQ as an **external version** on every index write and delete. The search engine rejects a write whose version is not higher than the stored one, so an old flag state arriving late is dropped. A delete that arrives before the add needs a tombstone that remembers its version; engines keep delete tombstones only for a limited time, so for long gaps the indexer double-checks existence in the metadata store before indexing a document for which it has seen no prior state, or the periodic reconciliation (comparing per-folder counts and MODSEQ between store and index) removes orphans. Document id is `(user_id, msg_id)`, routing is `user_id`.

**Flags in the index?** Trade-off:
- **In the index:** `is:unread from:alice` is a single query. Cost: every flag change (2 billion a day, more than deliveries) is a document update, and updates in these engines are delete-plus-reindex of the document; "mark all read" becomes 80,000 updates.
- **Not in the index:** indexing volume drops to deliveries and deletes. Flag filters are applied after the search by joining result ids against the metadata store; cheap for selective text queries, poor for "all unread from this year".

A reasonable position: index flags, but coalesce updates (latest state per message within a few seconds wins, by MODSEQ), send bulk flag changes through the bulk lane, and serve pure flag views (unread, starred) from the metadata store rather than search.

#### K8. [Staff] IMAP resynchronisation

**What the server must have kept:**
- For changes and additions: each message row carries the MODSEQ of its last change. "Everything in this folder with `modseq > :client`" via `ix_modseq` returns new messages and flag changes.
- For deletions: the rows are gone, so the server needs **tombstones**: the `expunged` table records `(folder, modseq, uid)` for every removed message. The response's `VANISHED` list is "tombstones with `modseq > :client`".
- `UIDVALIDITY` unchanged, or the client's cache is void regardless.

**Retention:** tombstones are tiny (about 30 bytes). Keeping 30 days covers nearly all reconnecting clients; purge by age in small batches. Record on the folder row the lowest MODSEQ for which tombstones are still complete (`vanished_floor_modseq`). A client presenting a MODSEQ below that floor cannot be given a correct deletion list. Fall back the way the protocol intends: the client learns the current UID set (a compact `UID SEARCH` / `UID FETCH 1:* (FLAGS)` driven by the chunked iterator of J4) and reconciles locally. That is bandwidth, not a re-download of bodies, because UIDs are still valid. The REST `changes` endpoint expresses the same thing as `resyncRequired: true`.

**Indexes:** `ix_modseq (user_id, folder_id, modseq)` on `message` and the primary key `(user_id, folder_id, modseq, uid)` on `expunged`. Both make "since X" a short range scan proportional to the number of changes, not to folder size. The cost is that `ix_modseq` is touched by every flag change (K2's trade-off again), which is the price of cheap sync.

Tie-in with A7: all of this assumes MODSEQ never goes backwards and UIDs are never reused, which is why failover must skip both counters ahead.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| `OutOfMemoryError` and humongous allocations on attachment download | Whole message and decoded part held as `byte[]` | Record part offsets at delivery; range-read and stream through a decoder; bounded slots; signed URLs for large parts |
| Delivery worker dies on crafted mail | Tree-building or recursive MIME parsing without limits | Streaming parser with depth, size and count limits; deliver degraded on failure |
| IMAP gateway old generation grows daily | Half-open connections never cleaned up; listeners retained by a singleton | Read-idle timeout (at least 30 min), keepalive, single cleanup on channel close, id-based registry |
| Gateway direct memory exhausted by one client | Writes queued faster than a slow client reads | Water marks, write only while writable, pull-based keyset chunks |
| List latency grows with scroll depth; duplicates while scrolling | `OFFSET` pagination, non-unique sort | Keyset on `(…, uid)` with a tie-breaker; opaque signed cursor; clustered primary key |
| Folder counts slow or wrong | `COUNT(*)` per request, or counters adjusted by requested rather than affected rows | Maintained counters in the folder row, adjusted by affected count; background reconciliation |
| Mail stops arriving during "mark all read"; replica lag | One huge range `UPDATE` holding range locks and the folder row | Chunk by UID with primary-key updates, one short transaction each |
| Deadlocks between delivery and flag updates | Inconsistent lock order | Folder row first, always; two folders in id order |
| Lost flag changes between devices | Read-modify-write of the flag set | Bitwise set/clear in SQL; `UNCHANGEDSINCE` as optimistic lock |
| Duplicate messages after a rebalance | At-least-once delivery | `delivery_dedup` row in the delivery transaction |
| One user's shard outage delays everyone on the partition | In-place retries block the partition | Retry tiers; safe because UIDs are assigned at commit |
| Consumer crash loop on one message | Poison that kills the process before the error handler runs | External attempt counter, quarantine after N, bounded parser |
| Mail visible in inbox but not in search | Bulk import sharing the indexing lane | Interactive and bulk lanes, per-user limits, index watermark with database merge |
| Clients re-download entire mailboxes after a failover | UIDVALIDITY bumped, or UIDs reused | Skip `uid_next` and MODSEQ ahead on promotion; semi-synchronous replication |
| Reconnect storm on gateway deploy | 200,000 connections dropped at once | Drain gradually with `BYE` and jitter; login rate limits; TLS resumption |
