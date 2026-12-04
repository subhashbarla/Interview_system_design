# 32 — Solution: Real-Time Messaging Gateway (Slack)

Staff-level reference guide for `32-problem-realtime-messaging-gateway.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A message is persisted in one short transaction that takes the channel's sequence lock, checks the client's dedup id, assigns the next per-channel sequence number, and writes an outbox row (topic 01). The change stream feeds Kafka keyed by channel id. A dispatcher tier consumes it and pushes each event only to gateways that have subscribed to that channel; gateways push to sockets. **Every hop is allowed to drop**: the dispatcher drops for a slow gateway, the gateway drops for a slow socket, and each tells the next layer down that there is a gap. The client holds a per-channel sequence position, detects gaps, and pulls what it missed over HTTP. The dense sequence number and the durable log are what make dropping safe; everything else is a latency optimization. Connections are cheap only if you keep per-connection state tiny, never queue without a bound, and never let clients reconnect all at once.

---

## 1. High-level design

```
   Clients (desktop, mobile)
     |  HTTPS: send, history, mark-read, connect ticket        |  WSS
     v                                                         v
+---------------------------+                    +---------------------------+
| API service (Spring MVC)  |                    | L4 LB + TLS termination   |
|  - send (seq + dedup)     |                    +-------------+-------------+
|  - history / catch-up     |                                  v
|  - ticket (admission)     |                    +---------------------------+
+------+-------------+------+                    | Gateway (Netty in a       |
       |             |                           | Spring Boot app), 160     |
       |             | write-behind cursors      |  conn registry            |
       |             v                           |  channel -> connections   |
       |      +-------------+                    |  per-channel last seq     |
       |      |   Redis     |<-- presence TTLs --+-------------+-------------+
       |      +-------------+                                  ^
       v                                                       | gRPC bidi streams:
+------------------------------+                               | subscribe(channel, lastSeq)
| PostgreSQL                   |                               | events / gap markers
|  channel shards: channel_seq,|                               | (ephemeral events go
|   channel_event, member,     |                 +-------------+-------------+
|   outbox                     |                 | Dispatcher, 40 nodes      |
|  user shards: user_channel   |                 |  channel -> subscribed    |
+--------------+---------------+                 |    gateways               |
               | CDC (topic 01)                  |  bounded queue per gateway|
               v                                 |  replay ring per channel  |
+------------------------------+   consume       +-------------+-------------+
| Kafka  channel.events        |---------------->|  (owns Kafka partitions)  |
| key = channel_id, 256 parts  |                 +---------------------------+
+------------------------------+
```

### Write flow (send a message)

1. Client draws an optimistic bubble and calls `POST /v1/channels/{id}/messages` with a `clientMsgId` (UUID generated once, reused on every retry).
2. API service checks membership (cached, K5), then in one transaction on the channel's shard: lock the `channel_seq` row, look up `clientMsgId`, and either return the earlier result or increment the sequence, insert the `channel_event`, and insert the outbox row.
3. Response carries `seq`. CDC publishes the event to `channel.events` (key = channel id).
4. The dispatcher that owns the partition appends the event to the channel's replay ring and offers it to each subscribed gateway's bounded queue. It never blocks.
5. The gateway encodes the frame once, groups the channel's connections by event loop, and writes to each connection that is writable. Connections that are not writable are marked as having a gap.
6. Each client applies the event if `seq == applied + 1`, drops it if lower, and fetches the missing range if higher.

### Read flow (connect and catch up)

1. Client calls `POST /v1/rt/tickets`. This is the admission-control point: it may answer `429` with `Retry-After`. On success it returns a gateway URL and a signed 30-second ticket.
2. Client opens the WebSocket with the ticket. The gateway verifies the signature locally, completes the upgrade, and off the event loop loads the user's channel list (Redis, falling back to the user shard).
3. Gateway subscribes the connection to its channels; for channels that were not yet subscribed on this node it sends `subscribe(channel, lastSeq)` upstream.
4. Client fetches unread state with one HTTP call, and catches up channel by channel with `GET /v1/channels/{id}/events?afterSeq=N` — for the visible channel first, the rest lazily.

Ephemeral events (typing, presence) skip the database and Kafka: gateway to dispatcher to subscribed gateways, lossy at every step.

---

## 2. Low-level design

### API contracts

```
POST /v1/channels/{channelId}/messages
Body: { "clientMsgId": "<uuid>", "text": "..." }
201:  { "messageId": 88120044, "seq": 4812, "epoch": 3, "ts": "2026-11-30T09:00:01.120Z" }
200:  same body                         # retry of an already-accepted clientMsgId
403 (not a member) / 429 (per-channel rate limit)

GET /v1/channels/{channelId}/events?afterSeq=4810&limit=200
200:  { "epoch": 3, "events": [ { "seq": 4811, ... }, ... ], "lastSeq": 4950 }

POST /v1/channels/{channelId}/read      Body: { "lastReadSeq": 4812 }      -> 204

GET /v1/unreads
200:  { "channels": [ { "channelId": ..., "lastSeq": 4950, "lastReadSeq": 4812, "mentions": 2 }, ... ] }

POST /v1/rt/tickets
200:  { "url": "wss://gw-17.rt.example.com/rt", "ticket": "<signed, 30 s>", "heartbeatMs": 30000 }
429:  Retry-After: 47
```

WebSocket frames (JSON text):

```
server -> client
  { "type": "hello", "sessionId": "...", "heartbeatMs": 30000 }
  { "type": "event", "channel": 771, "epoch": 3, "seq": 4812, "kind": "message",
    "messageId": 88120044, "clientMsgId": "<uuid>", "user": 9001, "ts": "...", "message": { full snapshot } }
  { "type": "typing", "channel": 771, "user": 9001 }                 # ephemeral, no seq
  { "type": "resync", "channels": [771, 902] }                       # "you may have missed events; pull"
  { "type": "reconnect", "withinMs": 240000 }                        # drain hint (J7)
client -> server
  { "type": "ping" }   { "type": "typing", "channel": 771 }   { "type": "presence_sub", "users": [ ... ] }
close codes: 4008 = too slow, reconnect and catch up; 1013 = try again later
```

`kind` is one of `message`, `edit`, `delete`, `reaction`, `member_joined`, `member_left`. Every kind takes a sequence number from the same per-channel counter, and every event carries the full current snapshot of the message it concerns.

### Schemas (PostgreSQL)

Channel shards (shard key `channel_id`):

```sql
-- Narrow, hot row kept apart from channel metadata so the lock and the updates stay cheap.
CREATE TABLE channel_seq (
    channel_id   BIGINT PRIMARY KEY,
    epoch        INT    NOT NULL DEFAULT 1,     -- bumped on failover with possible data loss (A7)
    last_seq     BIGINT NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

CREATE TABLE channel_event (
    channel_id     BIGINT      NOT NULL,
    seq            BIGINT      NOT NULL,
    kind           SMALLINT    NOT NULL,
    message_id     BIGINT      NOT NULL,
    sender_id      BIGINT      NOT NULL,
    client_msg_id  UUID,
    body           JSONB       NOT NULL,        -- full message snapshot after this event
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, seq)               -- catch-up: range scan (channel_id, seq > ?)
);

-- Idempotent send. Partial: only sends carry a client id.
CREATE UNIQUE INDEX ux_event_client_msg
    ON channel_event (channel_id, sender_id, client_msg_id)
    WHERE client_msg_id IS NOT NULL;

CREATE TABLE channel_member (
    channel_id  BIGINT   NOT NULL,
    user_id     BIGINT   NOT NULL,
    joined_seq  BIGINT   NOT NULL,
    role        SMALLINT NOT NULL DEFAULT 0,
    PRIMARY KEY (channel_id, user_id)           -- "is user in channel": point lookup
);
-- plus the outbox table from topic 01
```

User shards (shard key `user_id`):

```sql
-- Reverse membership and the read cursor in one row: connect-time load is one range scan.
CREATE TABLE user_channel (
    user_id        BIGINT  NOT NULL,
    channel_id     BIGINT  NOT NULL,
    last_read_seq  BIGINT  NOT NULL DEFAULT 0,
    mention_count  INT     NOT NULL DEFAULT 0,
    member_seq     BIGINT  NOT NULL,            -- seq of the join/leave event that last touched this row
    muted          BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (user_id, channel_id)
);
```

### Key classes: Observer and Backpressure

```java
/** One per WebSocket. All mutable state is touched only on the connection's event loop. */
final class ClientConnection {
    private final Channel ch;
    private final long userId;
    private final Set<Long> channels = new HashSet<>();   // what to unsubscribe on close
    private final Set<Long> gapped = new HashSet<>();     // channels where a durable event was dropped
    private long unwritableSinceNanos;

    EventLoop eventLoop() { return ch.eventLoop(); }
    // offer(...) and onWritabilityChanged(...) in section 4.2
}

/** Observer registry: channel -> subscribed connections on this node. */
final class ChannelSubscriptions {
    private final ConcurrentHashMap<Long, Set<ClientConnection>> byChannel = new ConcurrentHashMap<>();
    // subscribe / unsubscribe / deliver in section 4.2
}

/** Upstream link to one gateway, owned by a dispatcher. Never blocks the Kafka poll thread. */
interface GatewayLink {
    boolean tryOffer(long channelId, long seq, byte[] event);   // false => buffer full, gateway now has a gap
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Connection tier | Netty directly, hosted in a Spring Boot app (lifecycle, config, Actuator on a separate port) | Control over buffers, watermarks, event loops, and shared `ByteBuf`s; 100,000 connections per node | **Spring WebFlux / Reactor Netty**: the same engine and viable; rejected only because the fan-out path wants direct control of reference-counted buffers and writability, which the reactive operators hide. **Servlet WebSocket (Tomcat)**: more memory per connection and blocking send semantics. **Virtual thread per connection**: workable (see topic 06 for the trade-offs) but gives less control over outbound buffering |
| Ordering | Dense per-channel sequence under a row lock | One agreed order, gap detection, O(1) "has unread" | **Timestamps / Snowflake ids**: no gap detection, commit order differs from id order (K2). **Vector clocks / CRDT**: solves a problem chat does not have; there is a server |
| Durable event bus | Kafka, key = channel id, fed by CDC | Per-channel order, replay, decouples send from delivery | **Redis Pub/Sub**: no durability or replay; a dispatcher restart is a silent gap. **Direct RPC from API to gateways**: the dual-write problem (topic 01) |
| Routing | Dispatcher tier with per-channel subscriptions over gRPC bidirectional streams | Each event goes only to gateways that need it; flow control via stream readiness | **Gateways as Kafka consumers**: 160 groups each reading everything (K6). **Per-user registry**: membership expansion on every message (A1) |
| Message store | PostgreSQL shards by `channel_id` | The send transaction (lock, dedup, insert, outbox) is single-shard | **Cassandra**: fine for history reads, but dense sequence assignment needs a compare-and-set per message (lightweight transactions), which is slow. Slack itself has publicly described a sharded MySQL (Vitess) store; the design is the same shape |
| Cursors, presence | Redis (write-behind for cursors, TTL keys for presence) | Absorbs 150,000 writes/s of low-value state | **Direct database writes**: saturates user shards with state nobody would miss 5 seconds of |
| Admission | Ticket endpoint over HTTP | Clients can read `429` and `Retry-After`; gateways never see unadmitted load | **Reject at the WebSocket handshake**: browsers cannot read the status or headers of a failed upgrade (J4) |

---

## 4. Production code and configuration

### 4.1 Send path: sequence, dedup, outbox in one short transaction

```java
@Service
public class MessageSendService {                         // not transactional; membership check and retries live here
    private final MembershipCache membership;
    private final MessageWriter writer;                   // separate bean so the proxy applies (topic 01, J2)

    public SendResult send(long channelId, long senderId, UUID clientMsgId, String text) {
        if (!membership.isMember(channelId, senderId)) throw new NotAMemberException();
        return writer.write(channelId, senderId, clientMsgId, text);
    }
}

@Component
class MessageWriter {
    private final JdbcClient jdbc;
    private final IdGenerator ids;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)
    public SendResult write(long channelId, long senderId, UUID clientMsgId, String text) {
        // 1. Serialize all writers of this channel. Held until commit, so seq order == commit order.
        ChannelPos pos = jdbc.sql("SELECT epoch, last_seq FROM channel_seq WHERE channel_id = :c FOR UPDATE")
                .param("c", channelId)
                .query((rs, n) -> new ChannelPos(rs.getInt("epoch"), rs.getLong("last_seq")))
                .single();

        // 2. Dedup under the lock: a concurrent retry is either committed and visible here, or waiting behind us.
        Optional<SendResult> prior = jdbc.sql("""
                SELECT message_id, seq, created_at FROM channel_event
                 WHERE channel_id = :c AND sender_id = :s AND client_msg_id = :m
                """)
                .param("c", channelId).param("s", senderId).param("m", clientMsgId)
                .query((rs, n) -> new SendResult(rs.getLong("message_id"), rs.getLong("seq"), pos.epoch(),
                                                 rs.getTimestamp("created_at").toInstant(), true))
                .optional();
        if (prior.isPresent()) return prior.get();        // nothing incremented, nothing published

        // 3. Next position, the event, and the outbox row, atomically.
        long seq = pos.lastSeq() + 1;
        long messageId = ids.next();
        Instant now = Instant.now();
        String body = MessageJson.snapshot(messageId, senderId, text, now);

        jdbc.sql("UPDATE channel_seq SET last_seq = :seq WHERE channel_id = :c")
                .param("seq", seq).param("c", channelId).update();
        jdbc.sql("""
                INSERT INTO channel_event (channel_id, seq, kind, message_id, sender_id, client_msg_id, body, created_at)
                VALUES (:c, :seq, 1, :mid, :s, :m, CAST(:body AS jsonb), :now)
                """)
                .param("c", channelId).param("seq", seq).param("mid", messageId)
                .param("s", senderId).param("m", clientMsgId).param("body", body)
                .param("now", Timestamp.from(now))
                .update();
        outbox.save(OutboxRecord.channelEvent(channelId, pos.epoch(), seq, "message", body));
        return new SendResult(messageId, seq, pos.epoch(), now, false);
    }
}
```

Five statements on one shard, about 3 ms. The unique index stays as a backstop for any code path that forgets the lock.

### 4.2 Gateway: registry, fan-out, and the slow-consumer policy

```java
final class ChannelSubscriptions {
    private final ConcurrentHashMap<Long, Set<ClientConnection>> byChannel = new ConcurrentHashMap<>();

    /** @return true if this is the node's first subscriber for the channel (subscribe upstream). */
    boolean subscribe(long channelId, ClientConnection c) {
        boolean[] first = {false};
        byChannel.compute(channelId, (k, set) -> {        // add INSIDE compute: atomic with removal of empty sets
            if (set == null) { set = ConcurrentHashMap.newKeySet(); first[0] = true; }
            set.add(c);
            return set;
        });
        return first[0];
    }

    /** @return true if the channel has no subscribers left on this node (unsubscribe upstream). */
    boolean unsubscribe(long channelId, ClientConnection c) {
        boolean[] last = {false};
        byChannel.computeIfPresent(channelId, (k, set) -> {
            set.remove(c);
            if (set.isEmpty()) { last[0] = true; return null; }
            return set;
        });
        return last[0];
    }

    /**
     * Fan one already-encoded event out to this node's subscribers.
     * The caller owns `encoded` and releases it after this returns.
     */
    void deliver(long channelId, ByteBuf encoded, boolean durable) {
        Set<ClientConnection> subs = byChannel.get(channelId);
        if (subs == null) return;

        // One task per event loop, not one per connection.
        Map<EventLoop, List<ClientConnection>> byLoop = new IdentityHashMap<>();
        for (ClientConnection c : subs) {                 // weakly consistent iteration; fine for delivery
            byLoop.computeIfAbsent(c.eventLoop(), l -> new ArrayList<>()).add(c);
        }
        byLoop.forEach((loop, conns) -> {
            ByteBuf shared = encoded.retainedDuplicate(); // +1 reference for this loop's task
            loop.execute(() -> {
                try {
                    for (ClientConnection c : conns) c.offer(channelId, shared, durable);
                } finally {
                    shared.release();
                }
            });
        });
    }
}

final class ClientConnection {
    private static final long MAX_UNWRITABLE_NANOS = TimeUnit.SECONDS.toNanos(10);
    // fields as in section 2

    /** Runs on this connection's event loop. Never queues beyond Netty's bounded outbound buffer. */
    void offer(long channelId, ByteBuf shared, boolean durable) {
        if (!ch.isActive()) return;
        if (!ch.isWritable()) {                           // outbound buffer above the high watermark
            if (durable) gapped.add(channelId);           // remember that this client must pull
            Metrics.dropped(durable).increment();
            if (System.nanoTime() - unwritableSinceNanos > MAX_UNWRITABLE_NANOS) {
                ch.writeAndFlush(new CloseWebSocketFrame(4008, "too slow"))
                  .addListener(ChannelFutureListener.CLOSE);
            }
            return;
        }
        // Same bytes for every recipient; the frame only wraps a reference.
        ch.writeAndFlush(new TextWebSocketFrame(shared.retainedDuplicate()), ch.voidPromise());
    }

    /** Called from the pipeline's channelWritabilityChanged. */
    void onWritabilityChanged() {
        if (!ch.isWritable()) { unwritableSinceNanos = System.nanoTime(); return; }
        if (!gapped.isEmpty()) {                          // socket drained: tell the client what to pull
            ch.writeAndFlush(new TextWebSocketFrame(Frames.resync(gapped)));
            gapped.clear();
        }
    }

    /** Called from channelInactive: the only place subscriptions are removed, so nothing can leak. */
    void onClosed(ChannelSubscriptions subs, UpstreamLinks upstream) {
        for (long channelId : channels) {
            if (subs.unsubscribe(channelId, this)) upstream.unsubscribe(channelId);
        }
        channels.clear();
    }
}
```

Pipeline and options:

```java
ServerBootstrap b = new ServerBootstrap()
    .group(bossGroup, workerGroup)
    .channel(EpollServerSocketChannel.class)
    .option(ChannelOption.SO_BACKLOG, 4096)
    .childOption(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
    .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(32 * 1024, 64 * 1024))
    .childOption(ChannelOption.TCP_NODELAY, true)
    .childHandler(new ChannelInitializer<SocketChannel>() {
        @Override protected void initChannel(SocketChannel ch) {
            ch.pipeline()
              .addLast(new FlushConsolidationHandler(64, true))      // fewer syscalls under fan-out bursts
              .addLast(new HttpServerCodec())
              .addLast(new HttpObjectAggregator(8 * 1024))
              .addLast(new TicketAuthHandler(ticketVerifier))        // local signature check, no I/O
              .addLast(new WebSocketServerProtocolHandler("/rt", null, false, 64 * 1024))
              .addLast(new IdleStateHandler(75, 0, 0))               // 2.5 missed 30 s heartbeats
              .addLast(new GatewayHandler(subscriptions, membershipLoader, upstream));
        }
    });
// No compression handler in the pipeline: see J1.
```

JVM for a 16 GB container: `-Xms6g -Xmx6g -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=5g -XX:NativeMemoryTracking=summary`.

### 4.3 Admission control at the ticket endpoint

```java
@RestController
class RealtimeTicketController {
    private final RateLimiter admission;          // Resilience4j; per-pod share of the fleet-wide connect budget
    private final TicketSigner signer;
    private final GatewayPicker gateways;
    private final StormState storm;               // spread window, raised by operators or by an error-rate trigger

    @PostMapping("/v1/rt/tickets")
    ResponseEntity<TicketResponse> issue(@AuthenticationPrincipal UserPrincipal user) {
        if (!admission.acquirePermission()) {     // non-blocking: limiter configured with timeoutDuration = 0
            long retryAfter = 2 + ThreadLocalRandom.current().nextLong(storm.spreadSeconds());
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .header(HttpHeaders.RETRY_AFTER, Long.toString(retryAfter))
                    .build();
        }
        String ticket = signer.sign(user.id(), Instant.now().plusSeconds(30));
        return ResponseEntity.ok(new TicketResponse(gateways.pick(user.id()), ticket, 30_000));
    }
}
```

Client backoff (full jitter): `delay = random(0, min(60 s, 1 s x 2^attempt))`, overridden by `Retry-After` when present.

### 4.4 Dispatcher: never block the poll loop on a gateway

```java
@Component
class ChannelEventDispatcher {
    private final GatewaySubscriptions subscriptions;     // channel -> links of subscribed gateways
    private final ReplayRing replay;                      // recent events per channel, bounded by bytes

    @KafkaListener(topics = "channel.events", groupId = "dispatcher", batch = "true")
    public void onEvents(List<ConsumerRecord<String, byte[]>> batch) {
        for (ConsumerRecord<String, byte[]> rec : batch) {
            long channelId = Long.parseLong(rec.key());
            long seq = EventHeaders.seq(rec);
            replay.append(channelId, seq, rec.value());
            for (GatewayLink link : subscriptions.linksFor(channelId)) {
                if (!link.tryOffer(channelId, seq, rec.value())) {
                    link.markGap(channelId);              // gateway will be told to resync this channel
                    Metrics.gatewayOverflow(link.gatewayId()).increment();
                }
            }
        }
    }                                                     // offsets commit after the batch: at-least-once
}
```

Each `GatewayLink` wraps a gRPC server stream with a bounded queue (a few thousand events or a few megabytes) drained by the stream's on-ready callback (`ServerCallStreamObserver.isReady()` / `setOnReadyHandler`). When the gateway re-subscribes or the queue drains, the link sends `gap(channel)`; the gateway asks for replay from its last delivered sequence, and if the ring no longer holds it, the gateway sends `resync` to that channel's connections.

Consumer settings follow topic 01 (cooperative assignor, static membership). The one topic-specific point: per-record work here is microseconds, so `max.poll.interval.ms` is never at risk as long as nothing in the loop can block.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Routing

| Option | Cost at peak | Verdict |
|---|---|---|
| (a) Broadcast to all gateways | About 140,000 events/s (35,000 messages plus ephemeral) x 160 gateways = 22 million gateway deliveries/s, of which each gateway discards the great majority. Grows with fleet size squared (more users means more events and more gateways) | Fine at 10 gateways; wrong at 160 |
| (b) Per-user registry | The router must expand membership for every event (a lookup of 10 to 200,000 members), then look up each member's gateway: 35,000 x average 200 members = 7 million registry lookups/s, mostly for offline users. The registry is also written on every connect and disconnect, which makes it the bottleneck in a reconnect storm | Works for direct messages and small groups; collapses on large channels |
| (c) Per-channel subscription | A gateway subscribes to a channel when its first local member connects. An average channel with 30 online members touches at most 30 of 160 gateways: about 140,000 x 30 = 4 million gateway deliveries/s worst case, all of them useful. Membership is expanded once, at connect time, on the gateway | **Chosen** |

With (c) the dispatcher needs no membership data at all: the gateways' subscriptions *are* the routing table, and they are soft state that is rebuilt by reconnecting. Channel-to-dispatcher ownership follows Kafka partition assignment; dispatchers publish which partitions they own, and each gateway keeps a stream to every dispatcher (160 x 40 = 6,400 streams) and sends each subscribe to the owner.

User-scoped events (cursor sync, "you were added to a channel") use the same mechanism with a per-user pseudo-channel.

#### A2. The 200,000-member channel

One `@channel` message:
- Send path: one transaction, one Kafka record. Trivial.
- Dispatcher: the channel is subscribed by all 160 gateways; 160 offers. Trivial.
- Gateways: 120,000 frames, about 750 per node, about 120 MB of socket writes in total. With the frame encoded once per node and shared by reference, the cost is 750 small writes per node. Fine.
- The expensive part is what the message *causes*: 120,000 clients mark the channel read (K4), many open the thread, and push notifications go to 80,000 offline members (another team's queue, but it is your event).

Reactions: 5% of 120,000 = 6,000 reactions in ten seconds. Each is a channel event fanned out to 120,000 connections: 6,000 x 120,000 = **720 million frames in ten seconds, 72 million frames/s** — eighteen times the entire fleet's normal load, from one channel. Fan-out cost is (events) x (audience), and in a big channel both grow with membership, so the cost is quadratic.

Changes:
1. **Coalesce reactions** for large channels: the dispatcher (or a small aggregator in front of it) holds reaction events per message for one to two seconds and emits one event with the new counts. 6,000 events become about 10; 1.2 million frames instead of 720 million. Each coalesced event still takes a sequence number, so ordering is unaffected.
2. **Tier ephemeral events by channel size**: no typing indicators above a few hundred members; presence is never pushed per channel (A5).
3. **Product limits**: restrict `@channel` and posting rights in very large channels, and require confirmation showing the audience size.
4. **Lazy delivery for non-visible channels**: for huge channels, a client that does not have the channel on screen gets only a compact "channel has new activity up to seq N" event (coalesced per second) and pulls when the user opens it.
5. Rate-limit durable events per channel at the send API, so a bot cannot generate this load by itself.

#### A3. Single points of failure

| Component | What stops | State to rebuild | Mitigation |
|---|---|---|---|
| Gateway node | 100,000 connections drop; no data lost | Clients reconnect to other nodes (+630 each across 159) and pull from their sequence positions | Jittered client backoff; nothing else needed for one node. The danger is many nodes at once (J4) |
| Dispatcher node | Delivery for its partitions' channels pauses until reassignment (seconds) | Subscriptions (gateways re-send them to the new owner) and the replay ring (rebuilt going forward) | Cooperative rebalancing and static membership (topic 01); new owner starts at the committed offset, so gateways see duplicates, not gaps (K6) |
| Kafka | Sends still succeed and are durable in the database/outbox; real-time delivery stops; clients see messages only when they poll or reconnect | Nothing; CDC resumes | RF=3, `min.insync.replicas=2`; clients fall back to slow polling of `GET /events` for the visible channel when no heartbeat-with-position arrives |
| Channel shard primary (sequence counters) | Sends to that shard's channels fail until failover; reads continue from replicas; delivery of already-committed events continues | Nothing if replication was synchronous; see A7 for the asynchronous case | Synchronous replica in a second zone; client retries with the same `clientMsgId` |
| Redis (cursors, presence, membership cache) | Presence goes blank; read cursors lose up to one flush interval; connect-time membership falls through to the user shards | Presence refills from heartbeats within 30 s | Cluster with replicas; rate-limit the database fallback so a Redis loss during a storm does not take the user shards with it |
| Ticket service | No new connections; existing ones unaffected | — | Stateless, widely replicated; tickets verified locally by gateways so there is no runtime dependency after issue |

#### A4. Durable versus ephemeral

| Event | Class | Path |
|---|---|---|
| Message, edit, delete | Must deliver | Database, outbox, Kafka, dispatcher, gateway; sequence-numbered |
| Reaction | Must converge (final counts correct), individual events may be coalesced | Same path, coalesced in large channels |
| Member joined / left | Must deliver, and must be ordered relative to messages | Same path, same sequence |
| Read-cursor sync to other devices | Best effort; the truth is fetched on reconnect | Ephemeral, user-scoped |
| Typing, presence | Best effort | Ephemeral; dropped first under any pressure |

Guarantees by layer: the database is the only component that guarantees anything permanently. Kafka gives at-least-once and per-channel order. The dispatcher and gateways are **at-most-once with gap signalling**: they may drop, but they say so. The **client** turns that into exactly-once on screen, using the dense sequence number to drop duplicates and detect gaps, and the history API to fill them. Stating that the client is the final arbiter, and that the server tiers are deliberately lossy, is the core of the design.

#### A5. Presence

Naive: every status change is pushed to everyone who could see the user. A user in a 50,000-person workspace flapping on a train generates 50,000 frames per flap; with 12 million users changing state a few times an hour, this is hundreds of millions of frames per second of information almost nobody is looking at.

Design:
- **State**: each gateway refreshes `presence:{user}` in Redis with a TTL slightly longer than the heartbeat, batched per node (one pipeline per second, not one write per heartbeat; see topic 06 for heartbeat ingestion). Offline is the absence of the key, so a crashed gateway's users expire by themselves.
- **Subscription by visibility**: a client subscribes to the users currently on screen (sidebar DMs, the open channel's visible member list), capped at a few hundred. Cost now scales with screens, not with workspace size.
- **Change propagation**: presence transitions are published as ephemeral events keyed by user; gateways deliver only to connections subscribed to that user. Debounce transitions (a user is not "away" until absent for 30+ seconds) so flapping networks produce nothing.
- **Coalesce**: batch presence changes to a client into one frame per second.
- **Pull for the rest**: opening a member list fetches presence for that page with one `MGET`.

Presence is the clearest case for availability over consistency: stale by tens of seconds is fine; being the reason messages are late is not.

#### A6. Latency versus throughput

| Hop | Budget (p99) | Batching knob | Cost |
|---|---|---|---|
| Client to API, send transaction | 60 ms | none | — |
| Commit to Kafka via CDC | 250 ms (typical 50–150) | connector poll, producer `linger.ms` 5 | The largest and most variable hop |
| Kafka to dispatcher | 20 ms | consumer `fetch.max.wait.ms` (keep low, e.g. 10–50) with `fetch.min.bytes` 1 | More fetch requests |
| Dispatcher to gateway (gRPC stream) | 20 ms | stream-level batching of events per write | A few ms |
| Gateway to socket | 20 ms | `FlushConsolidationHandler` groups flushes within an event-loop iteration | Sub-millisecond in practice |
| Network to client | 100 ms | — | — |
| **Total** | about 470 ms | | |

Coalescing that is worth more than it costs: flush consolidation (fewer syscalls during bursts), reaction coalescing (A2), presence batching (A5), typing indicators sent at most once every few seconds per user.

**Fast path option.** If CDC lag dominates, the API service can, after commit, send the event straight to the owning dispatcher as a hint, while the Kafka path remains the guarantee. Dispatchers and clients already drop duplicates by sequence number, so the second arrival is free. The new problem is ordering: hints from two API pods can arrive as 42 then 41. The client's gap logic handles it (it buffers 42 briefly and 41 arrives), but only if the gap timer waits a few hundred milliseconds before fetching, or every such inversion becomes an HTTP call. It also adds a best-effort side channel that will mask a broken guaranteed path unless you monitor CDC lag separately. Default: tune CDC first; add the hint path only with evidence.

#### A7. [Staff] Region failure

**Connections.** Four million clients reconnect to the two surviving regions. This is a reconnect storm by design, so the J4 machinery (ticket admission, jitter) is what keeps the survivors alive, and the survivors must be provisioned for it: each must take half of the failed region's connections (6 million instead of 4 million, so 60 gateways' worth of load against about 53 provisioned per region if the 160 are split evenly). Either provision each region for 60 or more, or accept that admission will hold some users out until capacity is added. Say the capacity number out loud; "we fail over" without it is not a plan.

**Sends.** Channels homed in the failed region cannot be sequenced until their shards are promoted in the standby region. Sends fail fast with a retryable error; clients keep the optimistic bubble in "sending" state and retry with the same `clientMsgId`. Channels homed elsewhere are unaffected except for members who are reconnecting.

**Sequence numbers.** With asynchronous replication, the standby may be missing the last few events of some channels. Suppose clients saw sequence 4812 and the promoted standby's `last_seq` is 4809. The next three sends are assigned 4810, 4811, 4812 — **the same numbers with different content**. A client holding `applied = 4812` drops them as duplicates. Messages are silently lost on screen, and different clients now disagree about the channel's content, permanently.

Fix: positions are `(epoch, seq)`. Promotion after a failover with possible loss bumps the epoch for every channel on the shard (one bulk update before accepting writes). Every event, history response and send response carries the epoch. A client that sees a higher epoch than its own discards its cached tail for that channel (anything it cannot confirm) and reloads recent history from the server; the lost three messages disappear from other people's screens, and the original senders' clients, which still hold them as locally authored, offer to resend. Dispatchers and gateways treat a higher epoch as a reset of their per-channel last-sequence tracking.

The alternative is synchronous cross-region replication of the channel shards: no loss, no epoch dance, 30–80 ms more on every send and availability coupled to the inter-region link. For a chat product either choice is defensible; what is not defensible is asynchronous replication with dense sequence numbers and no epoch.

**Old region returns**: fenced from accepting writes by the shard map's epoch; its unreplicated tail is extracted for a repair tool (offer to restore to the channel as new messages), not merged automatically.

### Java, Spring Boot, and concurrency

#### J1. Connection memory

**Without compression, TLS terminated upstream:**

| Item | Per connection | 100,000 connections |
|---|---|---|
| Netty channel, pipeline, handlers' contexts | 3–5 KB heap | 0.4 GB |
| Session object, 50 channel ids, registry entries (about 50 x 50 B) | about 4 KB heap | 0.4 GB |
| Kernel socket buffers (outside the JVM, inside the container's accounting) | 8–20 KB typical when mostly idle | 1–2 GB |
| Netty outbound buffer | zero when idle; capped near the 64 KB high watermark when the client is slow | worst case bounded by policy |

Roughly 1 GB of heap and 1–2 GB of kernel memory. Comfortable.

**With per-message deflate and context takeover**, each connection keeps a compressor and a decompressor alive for its lifetime. zlib's documented footprint is about `(1 << (windowBits + 2)) + (1 << (memLevel + 9))` for deflate — 128 KB + 128 KB = 256 KB at the defaults (window 15, memory level 8) — plus about 32–44 KB for inflate. Call it **300 KB per connection, all native**: 100,000 x 300 KB = **30 GB**. The container has 16.

**Why the heap looks fine:** none of this is Java heap. zlib state is allocated with native `malloc` by the JDK's zip library, and it is not counted against `-XX:MaxDirectMemorySize` either. The JVM never throws `OutOfMemoryError`; the kernel's OOM killer ends the process. Look at container RSS against the limit, `jcmd VM.native_memory` (which, as far as I know, does not attribute zlib's allocations, so the tell is RSS far above what NMT accounts for), and the count of live compressor objects in a heap histogram — a small Java object per connection standing in for 300 KB each.

**Keeping the savings:**
1. Negotiate **no context takeover** in both directions, so compression state does not persist between messages. Compression ratio on 1 KB JSON frames drops sharply, which leads to the next option. (How Netty exposes this depends on the handshaker configuration and version; check that the encoder is actually released between messages.)
2. **Do not compress small frames at all**; compress only large payloads (bootstrap, history) — and those go over HTTP, where the response is compressed per request with no long-lived state.
3. **Make the frames smaller**: short keys or a binary encoding, and send deltas (reaction counts) instead of snapshots where order permits.
4. If context takeover is really needed, shrink the window and memory level (for example window 11, level 4: roughly 8 KB + 8 KB), accepting a lower ratio.

Chosen: no WebSocket compression on the gateway; compact frames; bulk data over HTTP.

**TLS:** terminate at the L4 load balancer or a sidecar proxy, not in the JVM. An `SSLEngine` per connection adds tens of kilobytes of buffers and session state (several gigabytes at 100,000 connections) and makes a reconnect storm a CPU event on the gateway (handshakes) as well as a memory one. Terminating upstream also lets the proxy tier absorb handshake cost and enforce connection-rate limits independently.

#### J2. Slow consumer

**Where the bytes go.** `writeAndFlush` never blocks. Netty appends the message to the channel's `ChannelOutboundBuffer` and returns. If the peer's TCP receive window is closed (a phone on a bad network acknowledges slowly), the kernel send buffer fills, the socket stops accepting bytes, and everything written afterwards sits in the outbound buffer — an unbounded linked list of direct buffers. A few thousand slow clients in busy channels each accumulate megabytes; direct memory hits its limit and allocation fails for every connection on the node. Nothing pushes back because the code never asks.

**What Netty provides.** Write-buffer watermarks: when a channel's pending bytes exceed the high watermark (64 KB by default), `channel.isWritable()` turns false and `channelWritabilityChanged` fires; it turns true again below the low watermark (32 KB). These are signals, not limits — the application must act on them.

**Policy (section 4.2):**
- Not writable, **ephemeral** event: drop silently. A typing indicator that is two seconds late is worse than none.
- Not writable, **durable** event: drop it too, but record the channel in the connection's `gapped` set. When the socket becomes writable again, send one small `resync` frame listing those channels; the client pulls the missing range over HTTP.
- Not writable for more than 10 seconds: close with code 4008. The client reconnects (through admission) and catches up.
- Never add an application-level queue on top; Netty's buffer bounded by the watermark is the queue. Worst-case memory per slow connection is about the high watermark plus one frame.

**Why dropping is safe.** Every durable event has a dense per-channel sequence number and lives in a durable, queryable log. The client knows its position and can fetch `afterSeq`. Without those two things, a drop is data loss, and you would be forced to buffer — which is how the node died. The dependency is the design: **make the pull path complete, then the push path may be lossy**.

**Allocation.** `new TextWebSocketFrame(json)` encodes the string to UTF-8 into a fresh buffer for every recipient: 750 encodes and 750 buffers per message on each node for the large channel. Encode once into a pooled `ByteBuf`, and give each connection a `retainedDuplicate()` — a tiny view sharing the same memory, with its own reader index and a shared reference count. Each write releases its reference when the bytes are sent or the write fails; the creator releases its own. (Reference-counting discipline and leak detection are topic 08.) The section 4.2 code also crosses to each event loop once per batch of connections rather than once per connection.

#### J3. Blocking on connect

**The loop.** A gateway has a small number of event-loop threads (typically two per core), each serving thousands of connections. A JDBC call in the handshake handler parks that thread for the query's duration (topic 11 covers why this is fatal in general). Normally connects arrive at about 30/s per node and the query takes 2 ms: 6% of one thread. With 30,000 simultaneous connects and a database slowed by the same storm to 20 ms, that is 600 thread-seconds of blocking spread over, say, 32 loops: every loop is stalled for about 19 seconds. During that time the loops do not read pings or write pongs for the 100,000 **existing** connections; clients' heartbeat timers (and the gateway's own idle handlers, firing late in a burst) declare those connections dead; those clients reconnect — to the same overloaded tier. Each reconnect adds another blocking query. The storm feeds itself: a recoverable blip becomes a full-node, then full-fleet, outage.

**Fix:**
1. Verify the ticket on the event loop (an HMAC check, microseconds, no I/O) and complete the upgrade immediately.
2. Load membership **off the loop**: an async Redis call, or a small bounded executor (for example 16 threads, queue of 500) for the database fallback. Return to the connection's event loop to register subscriptions.
3. Until subscriptions are in place the connection is "connected, not yet subscribed"; the client learns it is live from a `hello` sent after registration, and it starts catch-up only then.
4. When the executor's queue is full, close the new connection with code 1013 (try again later). New arrivals pay; existing connections are untouched.
5. The real bound sits earlier: ticket admission (J4) limits how many handshakes can arrive at all.
6. Guard rail: run a blocking-call detector such as BlockHound in tests, and alert on event-loop task latency.

#### J4. Reconnect storm

**Offered load versus capacity.** 12 million clients reconnecting "immediately" is 12 million connects within a second or two. Normal is about 3,300/s. Per connection the system pays: a TLS handshake at the proxy tier, a ticket, a membership load (one range scan or one cache read), 50 subscription inserts on the gateway, then the client's bootstrap and catch-up requests (unread state plus history for at least the visible channel). A gateway can register perhaps 500 new connections per second without hurting existing ones: 160 x 500 = 80,000/s fleet-wide. But the first thing to break is not the gateways, it is the **stateful tier behind them**: the user shards serving membership and unread queries, and the channel shards serving catch-up. If those can take an extra 30,000 queries/s safely, then 30,000 connects/s is the real budget.

**Client backoff.** Plain exponential backoff synchronizes: everyone fails at t=0, retries at t=1, t=2, t=4, in waves as tall as the first. Use **full jitter**: `delay = random(0, min(cap, base x 2^attempt))`, with a cap around 60 seconds, and add jitter even to the *first* reconnect after an unexpected close (random 0–5 s), because the first wave is the largest. Honour server hints over the local schedule.

**Server-side admission.** The browser WebSocket API reports a failed handshake only as an error event: no status code, no headers, so a `503` with `Retry-After` on the upgrade is invisible to web clients. Two workable channels for the hint:
- **A ticket step over plain HTTP before the WebSocket** (section 4.3). The client can read `429` and `Retry-After`. Admission is a token bucket sized to the downstream budget. During a storm the server spreads `Retry-After` uniformly across the expected recovery time, which converts a spike into a flat line. Gateways only ever see admitted clients, and they verify the ticket locally, so the gateway tier has no dependency on an auth service at the worst moment. This is the design chosen.
- Accept the upgrade and immediately send a close frame with code 1013 and a delay in the reason. It works, but pays the upgrade cost for every rejected client.

**Cheaper reconnects.**
- The client already holds per-channel positions, so catch-up is a set of small `afterSeq` range reads, not a bootstrap. Do it for the visible channel only; fetch unread state for the rest in one call and pull channels when opened.
- Cache the user's channel list in Redis with a version, so the membership load during a storm is a cache read, not a database query.
- For a brief drop where the same gateway is still up, a session-resume token lets the gateway keep the subscriptions for a short grace period (30 s) and skip the load entirely. It does not help when the gateway itself was lost.
- Serve workspace metadata (users, channel names) from the client's local cache with a version check, not a refetch.

**Recovery time.** 12 million / 30,000 per second = 400 seconds, about seven minutes, with a flat admission rate. Users see "reconnecting…" with cached content readable and sends queued locally. If Redis absorbs membership and only the visible-channel catch-up reaches the database, the budget may rise towards the gateways' 80,000/s and recovery drops to about two and a half minutes. The numbers matter less than having decided them in advance and having the admission rate as a live control.

#### J5. Subscription registry (Observer)

**Collections.** `ConcurrentHashMap<Long, Set<ClientConnection>>` with `ConcurrentHashMap.newKeySet()` for the subscriber sets. `CopyOnWriteArraySet` copies the whole array on every add and remove, and `contains`/`add` are linear: adding 750 connections one at a time to a large channel's set during a storm is O(n²) copying, on the hot path, generating garbage. Its one advantage — snapshot iteration — is not needed: delivery tolerates weakly consistent iteration (a connection added mid-iteration may or may not get this event, and its catch-up covers that).

**The race.** `subscribe` obtains the set inside `computeIfAbsent` but calls `add` **after** the map operation has returned. Interleaving: thread A (`unsubscribe`, last member) runs `computeIfPresent`, removes its connection, sees the set empty, returns `null` — the mapping is removed. Thread B (`subscribe`) had already fetched the same set from `computeIfAbsent` just before, and now adds its connection to a set that is no longer in the map. B's connection is subscribed to nothing, silently, forever. Fix: do the `add` inside `compute`, so that add and remove-if-empty are both atomic per key (section 4.2). The same atomic step yields "first subscriber" and "last subscriber" flags, which drive the upstream subscribe and unsubscribe; those must be sent in that order per channel (for example, from a single-threaded upstream writer per channel hash) or an unsubscribe can overtake a subscribe.

**Crossing event loops.** A `Channel` must be written from its own event loop (Netty will hop for you, but as one task per write). Group the channel's subscribers by event loop and submit one task per loop that iterates its connections: with 32 loops, at most 32 submissions per message instead of 750. For very large channels, keep the per-channel subscriber structure already partitioned by loop so that even the grouping pass disappears.

**The leak.** Almost always: subscriptions are added in one place and removed in a handler that is not reached on every close path — the WebSocket close-frame handler runs on a clean close, but not on a TCP reset, an idle timeout, or an exception in the pipeline. Make removal structural: each connection owns the set of channels it subscribed to, and **`channelInactive`** — which Netty fires exactly once for every way a channel can die — is the only place that unsubscribes (section 4.2, `onClosed`). Also guard the opposite race: a membership load that completes after the connection has already closed must check `isActive` on the event loop before registering. Monitor `registered connections` against `open channels`; they must be equal. (Heap-dump technique is topic 06.)

#### J6. Memory budget

| Part | Budget | Pinned by |
|---|---|---|
| Java heap | 6 GB (live set about 1.5–2 GB: sessions, registry, per-channel last-seq maps) | `-Xms6g -Xmx6g` |
| Direct buffers (Netty pooled arenas: inbound reads, shared event buffers, outbound buffers of slow clients) | 5 GB cap, normally well under 1 GB | `-XX:MaxDirectMemorySize=5g`; Netty honours it when sizing its pool. The watermark policy (J2) is what keeps actual use low |
| Metaspace, code cache, thread stacks, GC structures | about 1 GB | defaults; ZGC's own overhead is a few percent of heap |
| Kernel socket buffers | 1–2 GB | bounded by sysctls for TCP buffer sizes; counted in the container's memory |
| Headroom | 2–3 GB | do not spend it |

Rules: heap plus direct limit plus the rest must be comfortably under the container limit — not `MaxRAMPercentage=75` with direct memory forgotten, since direct memory defaults to roughly the heap size and the two together can exceed the container. Use the pooled allocator with the arena count left proportional to cores; each arena retains chunks, which is the price of not allocating per message.

**Collector.** Generational ZGC. The live set is large and long-lived (connections live for an hour), allocation is modest (tens of megabytes per second once frames are shared), and what matters is that no pause approaches the heartbeat interval. G1 would also cope, but a mixed collection over a 2 GB live set of small, pointer-rich objects is exactly where its pauses stretch.

**What can still stall the process:** a reconnect storm promoting a hundred thousand new session graphs at once while the old ones die (allocation spike; give the heap headroom); time-to-safepoint outliers; container CPU throttling, which looks identical to a GC pause from the client's side (topic 01, J7); and transparent huge page compaction or swapping at the node level. Pauses longer than the heartbeat tolerance cause mass disconnects, so alert on safepoint time and on CFS throttling, not only on GC time.

#### J7. [Staff] Deploying stateful gateways

Killing a gateway is a 100,000-connection reconnect; killing them in quick succession is J4 with extra steps. Design the deploy as a **controlled migration at a rate the system already handles**.

1. **Batch size**: 5% of the fleet (8 nodes, 800,000 connections) at a time, spread across zones.
2. **Drain protocol** per node: fail readiness so the ticket service stops assigning it; then send `reconnect {withinMs: 240000}` to its connections. Each client picks a random moment in the window, obtains a ticket, opens the **new** connection first, waits for `hello`, then closes the old one (make-before-break). The user sees nothing; the sequence positions make the overlap harmless (duplicates are dropped).
3. **Rate**: 800,000 connections over 4 minutes is about 3,300 connects/s — equal to the normal background rate, so the fleet runs at twice normal connect load during a batch. That is the number to validate in load tests and to keep under the admission budget.
4. After the window, close stragglers with 1013, wait for in-flight writes, then stop. `terminationGracePeriodSeconds` must exceed window plus margin (for example 330 s), or Kubernetes will kill the pod mid-drain and turn the graceful path into the ungraceful one.
5. **Duration**: 20 batches x about 6 minutes (4 drain, 2 start and warm) = about two hours. Automate it with a halt condition on resync rate, connect error rate and delivery latency.
6. Old clients that do not understand `reconnect` are simply closed in slices at the same rate; their jittered backoff does the rest.

**After the deploy.** Connections are long-lived, so the fleet does not rebalance itself: the last batch of new nodes is nearly empty and the earlier ones are overfull. Three remedies together: the ticket service assigns by least connections (it knows gateway load, which an L4 balancer's round-robin does not); a maximum connection age with jitter (for example 2–4 hours) continuously recycles connections through the assigner; and the drain order fills new nodes from the batch being drained. Without them, the first node to fail after a deploy is one holding 140,000 connections.

Also plan for the dispatcher tier: its deploys trigger partition movement, so use static membership and a restart shorter than the session timeout (topic 01, K6), and let gateways' re-subscribe with last sequence close the seam.

### Database, transactions, and Kafka

#### K1. Idempotent send

**Key.** `clientMsgId`: a UUID generated by the client when the user presses send, stored with the pending message, reused for every retry including after an app restart. Uniqueness is scoped to `(channel_id, sender_id, client_msg_id)` — scoping to the sender stops one user from suppressing another's message by guessing ids.

**Where the index lives.** On the channel shard, on `channel_event` itself, as a partial unique index. Because the dedup scope includes `channel_id`, the check is single-shard and inside the same transaction as the insert; no separate idempotency store is needed (contrast the general-purpose key table in topic 02). Rows are never purged while the message exists, so a retry a week later is still caught.

**Concurrent retries (section 4.1).** Both transactions request the `channel_seq` row lock. The first acquires it, finds no prior event, assigns sequence 4812, inserts, commits. The second was blocked on the lock; it now proceeds, and its dedup query — a fresh statement at `READ COMMITTED` — sees the committed row and returns the same `messageId` and `seq` with `200`. Neither caller can tell which was first, and the sequence counter moved once. If the lock were not taken first, both would pass the check, both would insert, one would fail on the unique index and roll back; correct but noisier, and it relies on catching the exception outside the transaction. The index remains as the backstop.

A retry with the same id but different text returns the original; the id identifies the user's act of sending, and an edit is a different command.

**The sender's client.** The optimistic bubble is keyed by `clientMsgId`. It is confirmed by whichever arrives first: the HTTP response or the WebSocket event carrying the same `clientMsgId`. On confirmation the client replaces the pending item with the server's version at its sequence position (it may move up if others' messages were sequenced first). It never renders the echo as a second message.

#### K2. Ordering

**Why timestamps and Snowflake ids fail.**
- Clocks differ between API pods by milliseconds; two messages one millisecond apart can be ordered either way, and a clock step can put a reply before its question.
- More fundamentally, an id assigned *before* commit does not reflect commit order. Transaction A takes id 41 and commits after transaction B with id 42. The change stream emits 42 then 41. A client that has rendered 42 receives an older-looking message later and must insert it above — or, if it paginates history by "after 42", never sees 41 at all (the skipped-row race from topic 01, K2).
- Sparse ids cannot reveal a gap: after 1700000000123, is 1700000000456 the next message or were three dropped? A lossy push path needs gap detection, so it needs density.

**Design.** `channel_seq.last_seq`, read under `SELECT ... FOR UPDATE`, incremented in the same transaction as the insert. The row lock is held until commit, so the next writer cannot even read the counter until the previous message is durable and visible: **sequence order equals commit order equals WAL order equals Kafka order** for a channel. Consequences: the change stream is in sequence order with no gaps; `afterSeq` pagination can never skip a row; a rollback releases the number unused (no holes, because the increment rolled back too).

Keeping the counter in its own narrow table rather than on the wide `channel` row keeps the lock from colliding with unrelated updates (renames, settings), keeps updates in place on the same page (hence the lower fill factor), and keeps vacuum cost small on a row updated thousands of times a day.

**Ceiling.** The lock is held for about 3 ms, so a single channel can accept roughly 300 events per second. Humans in the largest channel do not approach that; integrations are rate-limited per channel at the API (on the order of one message per second per app is typical for such products). Bursts above the ceiling queue on the lock for milliseconds, bounded by `lock_timeout`. Reactions in huge channels are the realistic risk, which is one more reason to coalesce them (A2) — before the sequencer, not after.

**Alternative.** A single in-memory sequencer per channel (the partition owner assigns numbers and group-commits batches) reaches tens of thousands of events per second per channel. Rejected by default: it makes a stateful service the write path's single writer, needs fencing on failover, and moves durability to an asynchronous step — real cost for a requirement chat does not have.

#### K3. Gaps, duplicates, reordering at the client

**How it happens despite an ordered log:**
1. A gateway dropped an event for a slow socket (J2): gap.
2. A dispatcher dropped for a slow gateway (K6): gap for every subscriber of that channel on that gateway.
3. Dispatcher failover: the new owner restarts from the committed offset and re-sends recent events: duplicates.
4. Reconnect: the client's catch-up fetch returns events up to 4950 while the new socket has already pushed 4948–4951: duplicates and overlap.
5. Make-before-break during a drain (J7): two live sockets for a few seconds: every event twice.
6. The sender receives its message as an HTTP response and as a pushed event.
7. A fast-path hint (A6) overtakes its predecessor: transient reordering.
8. Region failover with an epoch change (A7): the tail is invalid.
9. Ephemeral and durable events travel different paths: a typing indicator can arrive after the message it preceded.

**Client algorithm**, per channel it has loaded: keep `epoch`, `applied` (highest contiguous sequence applied), and a small buffer of out-of-order events.
- `event.epoch > epoch`: discard cached tail, reload recent history, set the new epoch.
- `event.seq <= applied`: duplicate; drop.
- `event.seq == applied + 1`: apply; then drain any buffered successors.
- `event.seq > applied + 1`: buffer it (bounded), and if the gap is still open after about 300 ms, call `GET /events?afterSeq=applied`. Apply the response through the same rules; anything pushed meanwhile is either buffered or dropped as a duplicate. One fetch in flight per channel; a `resync` frame triggers the same fetch immediately.
- For channels not loaded, keep nothing: `GET /v1/unreads` gives `lastSeq`, and opening the channel loads a page.

Because all three sources (push, catch-up, send response) go through the same sequence rules, races between them need no special cases.

**Edits and deletions.** They are events with their own sequence numbers, each carrying the full current snapshot of the message (event-carried state transfer; topic 01, K4). Applying events in sequence order converges by construction; a client that jumped a gap via catch-up gets the same events in the same order. A deletion is a tombstone snapshot, so a late-arriving duplicate of the original message cannot resurrect it — it is dropped by the sequence rule before content is considered.

#### K4. Read cursors

**Schema.** `user_channel(user_id, channel_id, last_read_seq, ...)` on the user shard. "Has unread" is `channel.last_seq > last_read_seq`: no counting, no scan — a direct benefit of dense per-channel positions. The channel's `last_seq` comes from a Redis key updated by a consumer of `channel.events` (and read with one `MGET` for the user's channels). Mention badges are a separate small counter maintained by a consumer and reset when the cursor passes the mention.

**Out-of-order devices.** Never move backwards implicitly:

```sql
INSERT INTO user_channel (user_id, channel_id, last_read_seq, member_seq)
VALUES (:u, :c, :seq, 0)
ON CONFLICT (user_id, channel_id) DO UPDATE
   SET last_read_seq = GREATEST(user_channel.last_read_seq, EXCLUDED.last_read_seq);
```

"Mark as unread" is an explicit, separate command that sets the position and carries a client timestamp, so that it is not undone by a stale forward update.

**Cutting the load.**
1. **Client debounce**: send the cursor after the user has dwelt on the channel for a second or two, and only the latest position; rapid channel-flipping produces one call, not twenty. Roughly a threefold reduction.
2. **Server write-behind**: the API writes the cursor to Redis (a Lua script or a `HSET` guarded by a max comparison, on `cursor:{user}`), marks the user dirty, and returns. A flusher drains dirty users every 5 seconds with one batched upsert per user shard. Many updates to the same `(user, channel)` in a window collapse into one, and thousands of single-row transactions become a few multi-row statements: 150,000 writes/s becomes a few thousand batched statements per second. (The general write-behind pattern and its repair jobs are topic 21.)
3. Reads of the cursor consult Redis first, then the database.

**Durability given up.** Up to one flush interval of read positions if a Redis node is lost before replication: some channels show as unread again. The user clicks them. Compare with messages: an acknowledged message that disappears is a broken promise; a channel that turns bold again is a shrug. Matching durability to the value of the data is the point of the question.

**Other devices.** The cursor update is published as an ephemeral, user-scoped event (`u:{userId}`); the user's other connections clear the badge. If it is dropped, the next `GET /v1/unreads` (on reconnect or app foreground) corrects it.

#### K5. Membership

**Two views.** `channel_member (channel_id, user_id)` on the channel shard answers "is this user in this channel" with a primary-key lookup, in the same shard as the send transaction. `user_channel (user_id, channel_id)` on the user shard answers "which channels" with one range scan that also returns the cursors. A single table cannot serve both without a scatter-gather for one of them.

**Source of truth and lag.** `channel_member` is authoritative. A join or leave is a transaction on the channel shard that updates membership, takes the next channel sequence number, and emits a `member_joined` / `member_left` event through the outbox. A consumer maintains `user_channel` idempotently, guarded by `member_seq` so that a replayed or reordered join/leave pair cannot leave the wrong final state. Lag is typically well under a second. While it lags: a user who just joined might not have the channel in a connect-time load, so the join is also delivered as a user-scoped event and the client subscribes explicitly; a user who just left might be subscribed on reconnect for a moment — which is why the reverse view is never used for authorization.

Authorization checks on send and history use `channel_member`, through a cache with a short TTL and explicit invalidation on membership events.

**Removal at sequence 900.** The `member_left` event *is* event 900 in the channel's ordered stream. The gateway processes the channel's events in order; on 900 it removes that user's connections from the channel's subscriber set (and the connection's own channel set) before it handles 901. Because the removal is **in-band with the data it protects**, there is no window in which 901 can be delivered first — which there would be if removals arrived on a separate control path.

**Backstops:**
- If the gateway is told of a gap for the channel (K6), it cannot know whether a removal was in it. On a gap it re-validates the channel's local subscribers against `channel_member` (batched), in addition to telling clients to resync.
- The history API always authorizes against the source of truth, so a removed user's client pulling `afterSeq=899` gets `403` and drops the channel.
- Periodic re-validation of each connection's subscriptions (for example every 10–15 minutes, jittered) bounds the damage of any bug.
- Removal from a workspace or session revocation closes the user's connections outright via a user-scoped control event.

#### K6. Dispatcher and Kafka

**Why gateways do not consume the topic.** Every gateway would need every partition (its users' channels are spread across all of them), each in its own consumer group: 160 groups reading the full stream, about 140 MB/s each, to discard well over 90% of it. Broker fetch load multiplies by 160; every gateway deploy is 256 partition assignments; and consumer lag on a gateway becomes delivery delay for 100,000 users. The dispatcher tier reads the stream once and forwards selectively.

**Head-of-line blocking.** If the poll thread writes synchronously to a gateway stream and that gateway is paused in GC, the write blocks once flow-control windows fill. The poll thread stops; every channel on those partitions stops for **every** gateway. Thirty seconds later the consumer exceeds its poll interval and is ejected, and the partitions move to another dispatcher, which blocks on the same gateway (the rebalance loop from topic 01, K6). One sick gateway halts delivery fleet-wide.

Redesign (section 4.4): the poll thread only calls `tryOffer` on a bounded, per-gateway queue; each stream drains its queue when the transport reports ready. **Overflow**: the event is not queued; the link records the affected channel in a gap set. When the stream is ready again the dispatcher sends a `gap(channel)` marker ahead of further events. The gateway asks for replay after its last delivered sequence; the dispatcher serves it from the replay ring if still present, otherwise the gateway sends `resync` to the channel's local connections and they pull from the API. A gateway that stays unready for tens of seconds is disconnected; it will re-subscribe with its positions when it recovers. One slow gateway now costs only its own users, and only latency.

**Hot key.** The 200,000-member channel is one key, hence one partition, but its *record* rate is limited by the sequencer to a few hundred per second — nothing for a partition. The heat is downstream: each record expands to 160 gateway offers and 120,000 socket writes. Splitting the key across partitions would not help and would destroy ordering. The remedies are the ones in A2 (coalescing, tiering ephemeral events), applied before fan-out. (Genuine hot-partition skew is topics 03 and 07.)

**Dispatcher failover.** Offsets are committed after a batch is offered, so the new owner starts at or before the last event the old one dispatched: **duplicates, not gaps**, as far as Kafka is concerned. Gateways drop events with `seq <= lastDelivered` for the channel. Gaps arise only if the old dispatcher had dropped events for a slow gateway and died before signalling; the re-subscribe carries the gateway's last sequence, and the new owner's first event for that channel will be non-contiguous, which the gateway treats as a gap. The seam is closed by positions, not by trust.

**Never on this topic:** typing indicators, presence, cursor sync. They are high-volume, worthless when late, and would add lag to the messages behind them. They take the direct, lossy path. Keep the durable topic for events that have a sequence number.

#### K7. Slow consumer, end to end

**Policy by layer:**

| Layer | Buffer | On overflow |
|---|---|---|
| Dispatcher to gateway | Bounded queue per gateway link | Drop, mark the channel as gapped for that gateway, signal when ready |
| Gateway to socket | Netty outbound buffer, bounded by the high watermark | Drop ephemeral silently; drop durable and add the channel to the connection's gap set; close after 10 s unwritable |
| Client | Small out-of-order buffer per loaded channel; nothing for unloaded channels | Discard buffer and refetch the page |

The invariant: **no layer queues without a bound, and every drop of a durable event is signalled to the next layer down**.

**Finding out and recovering without reconnecting.** When the socket becomes writable, the gateway sends one `resync` frame listing the gapped channels (section 4.2). For channels the client has loaded, it fetches `afterSeq=applied`; for the rest it refreshes unread state. The connection stays up, so there is no ticket, no membership load, no storm contribution.

**Why not re-push the backlog.** The client fell behind because its link cannot carry the push rate; replaying the backlog on the same link, on top of live traffic, guarantees the next overflow. Pull inverts control: the client asks for pages at the rate it can absorb, for the channels the user is actually looking at, and the server compresses the HTTP responses. To prevent flapping:
- After a resync, the gateway keeps the connection in a **degraded mode** for a period: it sends only compact "channel X has activity up to seq N" notices, coalesced per second, plus full events for the single channel the client declares as visible. Everything else is pulled on demand.
- Exit degraded mode only after the socket has stayed writable for some time (hysteresis).
- Mobile clients should run in this mode by default when backgrounded or on a poor network.
- Count resyncs per connection; a connection that resyncs repeatedly is demoted further (unread-state polling only) rather than disconnected and re-admitted in a loop.

**[Staff] SLOs and metrics.**
- **Delivery latency**: commit time to socket write, p50/p99, measured by the gateway from the event's commit timestamp, split by channel-size tier. This is the user-facing SLO (99% under 500 ms).
- **Resync rate**: resync frames and 4008 closes per connection-hour. This is the health of the lossy path; a rise means some layer is dropping.
- **Catch-up volume**: `GET /events` requests/s and rows returned; a leading indicator of both storms and silent push failures.
- **Connect rate and admission rejections**; ticket `429` ratio.
- **Unwritable connections** per node and dropped-event counters by class (ephemeral, durable).
- **Dispatcher**: consumer lag in seconds, per-gateway queue depth and overflow count.
- **Gateway**: event-loop task latency, direct memory used against limit, RSS against container limit, registered connections versus open channels.
- **CDC lag** (commit to Kafka), monitored separately so a fast path cannot hide it.

Page on **delivery latency p99 for small channels** (the common case, where there is no excuse) together with **resync rate**. CPU, memory and lag explain an incident; those two tell you whether users are having one.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| OOM-kill with a healthy heap after enabling compression | Per-connection zlib contexts, about 300 KB native each | No context takeover or no WebSocket compression; compact frames; bulk data over HTTP |
| Direct memory climbs until the node dies | `writeAndFlush` to non-writable channels; unbounded outbound buffer | Watermarks; check `isWritable`; drop, mark gap, `resync`; close after a deadline |
| Healthy connections time out during a reconnect burst | Blocking membership load on the event loop | Verify ticket on loop; load off loop with a bounded executor; reject new arrivals when full |
| Fleet cannot recover after a mass disconnect | Synchronized reconnects exceed downstream capacity | Full-jitter backoff; HTTP ticket admission with `Retry-After`; cached membership; lazy catch-up |
| One channel generates more traffic than the rest combined | Reactions/typing in a huge channel: events x audience | Coalesce reactions; disable typing above a size; activity notices instead of full events |
| Duplicate messages after a retry | No idempotency on send | `clientMsgId`, checked under the channel sequence lock; unique index backstop |
| Clients disagree on order, or miss a message when paginating | Ids assigned before commit; sparse ids | Dense per-channel sequence under a row lock held to commit |
| Lost subscriptions under churn | `add` outside the atomic map operation | Add and remove-if-empty inside `compute` |
| Registry holds dead connections | Cleanup not on every close path | Unsubscribe only in `channelInactive`; check `isActive` before late registration |
| One slow gateway stalls everyone | Synchronous stream writes from the Kafka poll loop | `tryOffer` to bounded per-gateway queues; gap markers; replay ring |
| Removed user still receives messages | Removal on a separate control path | Membership change as an in-band sequenced event; revalidate on gaps |
| User shards saturated by mark-as-read | 150,000 low-value writes/s | Client debounce; Redis write-behind; `GREATEST` guard |
| New messages vanish after a region failover | Sequence numbers reused after asynchronous-replication loss | `(epoch, seq)` positions; bump epoch on lossy promotion |
| Deploy causes a reconnect storm, then imbalance | Abrupt node kills; long-lived connections | Drain with `reconnect` window and make-before-break; least-connections assignment; max connection age |
