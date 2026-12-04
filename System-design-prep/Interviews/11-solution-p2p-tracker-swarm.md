# 11 — Solution: Tracker and Swarm Coordination (BitTorrent)

Staff-level reference guide for `11-problem-p2p-tracker-swarm.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** A tracker is a soft-state, in-memory rendezvous table served from Netty event loops. Every request is handled to completion on the event loop with memory-only work measured in microseconds; nothing on that path may touch a database, a disk, a blocking queue, or a Kafka `send()`. Peers are packed into `long`s inside segmented primitive arrays (one peer = 8 bytes, zero objects), so the collector has almost nothing to trace. Peer lists are never made durable: clients re-announce and rebuild them, and a fuzzy local snapshot plus a warm standby cover restarts. Only the torrent/user registry and ratio totals live in PostgreSQL. Stats leave through bounded, non-blocking queues; because clients send *cumulative* counters, the ratio stream is self-healing and only terminal events need a durable path. The fleet is sized for bandwidth and failure, not memory, and the tracker regulates its own load through the announce interval and `numwant`.

---

## 1. High-level design

```
 Clients (UDP 85%, HTTP 15%)
        |   one service address (anycast / DNS); any node may receive any packet
        v
 +------------------------------------------------------------------+
 | Tracker node  (x6: 16 cores, 10 GbE, 6 GB heap)                   |
 |                                                                  |
 |  Netty native epoll: 16 event loops, one SO_REUSEPORT socket each |
 |    connect  -> stateless HMAC connection id (no lookup)           |
 |    announce -> owner = rendezvous-hash(info_hash)                 |
 |          | owner is this node            | owner is another node  |
 |          v                               +--> forward (1 hop) ----+--> owner node
 |  Swarm store, on heap, primitives only                            |
 |    registry: info_hash -> Swarm -> segments of packed long[]      |
 |  Passkey table, torrent whitelist: fully in memory                |
 |          | offer() - never blocks                                 |
 |          v                                                        |
 |  bounded queues --> publisher threads --> Kafka                   |
 |  snapshot thread --> local disk     replica stream --> standby    |
 +------------------------------------------------------------------+
            |                    |                         ^
            v                    v                         | registry refresh (off the hot path)
   tracker.swarm-sample     tracker.ratio            +-------------+
   (lossy, 1% sample)       (key = user_id)          | PostgreSQL  |
            |                    |                   | users,      |
            v                    v                   | torrents,   |
      ClickHouse rollups    Ratio consumer --------> | user_stats, |
                            (delta from cumulative)  | peer_session|
                                                     +-------------+
```

### Write flow (announce)

1. Datagram arrives on one of 16 sockets; the kernel picks the socket by hashing the source address, so a client stays on one event loop.
2. Handler checks length, then validates the connection id by recomputing an HMAC (no state). Invalid: drop silently.
3. Private mode: passkey resolved from the in-memory table (HTTP path carries it in the URL; a miss is a rejection, never a database call).
4. If this node does not own `hash(info_hash)`, forward the datagram to the owner over the internal network. All nodes share the service address, so the owner answers the client directly; where that is not possible the receiving node relays the reply.
5. Owner: look up or create the `Swarm`, take its monitor for a few hundred nanoseconds, upsert (or remove on `stopped`) the packed peer, and copy up to `numwant` random peers straight into the response buffer.
6. Write the response; flush once per read batch.
7. `offer()` a stats record to a bounded queue if the announce is private or falls in the 1% sample. A full queue increments a drop counter and nothing else.
8. Asynchronously: the upsert is appended to the batch going to the standby node.

### Read flow (scrape)

Seeder, leecher and completed counts are counters maintained on the `Swarm`; scrape reads three integers per requested `info_hash`. No scan.

### Background, never on an event loop

- **Sweeper:** walks swarms continuously, expiring peers older than the TTL, one segment at a time.
- **Snapshot:** every 5 minutes, copies each segment under its lock and writes sequentially to local disk (K2).
- **Registry refresh:** applies user/torrent changes from PostgreSQL to the in-memory tables.
- **Publishers:** drain the stats queues into Kafka.

---

## 2. Low-level design

### Protocol contracts

UDP (BEP 15), all integers big-endian:

```
connect  request  (16):  protocol_id=0x41727101980 (8) | action=0 (4) | transaction_id (4)
connect  response (16):  action=0 (4) | transaction_id (4) | connection_id (8)

announce request  (98):  connection_id (8) | action=1 (4) | transaction_id (4) | info_hash (20)
                         | peer_id (20) | downloaded (8) | left (8) | uploaded (8)
                         | event (4: 0 none, 1 completed, 2 started, 3 stopped)
                         | ip (4) | key (4) | num_want (4, -1 = default) | port (2)
announce response:       action=1 (4) | transaction_id (4) | interval (4) | leechers (4) | seeders (4)
                         | N x [ ipv4 (4) | port (2) ]

scrape   request:        connection_id (8) | action=2 (4) | transaction_id (4) | N x info_hash (20)
scrape   response:       action=2 (4) | transaction_id (4) | N x [ seeders (4) | completed (4) | leechers (4) ]
error    response:       action=3 (4) | transaction_id (4) | message
```

HTTP (BEP 3 / BEP 23):

```
GET /announce?info_hash=<20 bytes url-encoded>&peer_id=...&port=6881&uploaded=..&downloaded=..&left=..
              &event=started&numwant=50&compact=1
GET /{passkey}/announce?...                       # private mode
200 (bencoded): d8:intervali1800e8:completei812e10:incompletei97e5:peers300:<6 bytes x 50>e
200 (bencoded): d14:failure reason23:unregistered torrent...e
```

Stats record on Kafka (`tracker.ratio`, key = `user_id`):

```json
{ "userId": 48211, "torrentId": 90133, "sessionKey": 7723491882341,
  "uploaded": 73400320, "downloaded": 1048576000, "left": 0,
  "event": "none", "trackerTs": 1764525851123 }
```

`uploaded`/`downloaded` are the client's cumulative session counters, passed through untouched. `trackerTs` is the tracker's receive time and is the ordering guard for the consumer (K3).

### Durable schema (PostgreSQL) — nothing here is read on the announce path

```sql
CREATE TABLE users (
    user_id     BIGINT PRIMARY KEY,
    passkey     BYTEA   NOT NULL,                 -- 16 random bytes
    enabled     BOOLEAN NOT NULL DEFAULT true,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_users_passkey ON users (passkey);
CREATE INDEX ix_users_updated ON users (updated_at);          -- incremental refresh into tracker memory

CREATE TABLE torrents (
    torrent_id  BIGINT PRIMARY KEY,
    info_hash   BYTEA   NOT NULL,                 -- 20 bytes
    private     BOOLEAN NOT NULL,
    completed   BIGINT  NOT NULL DEFAULT 0,       -- flushed periodically from memory; approximate
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_torrents_info_hash ON torrents (info_hash);
CREATE INDEX ix_torrents_updated ON torrents (updated_at);

CREATE TABLE user_stats (
    user_id     BIGINT PRIMARY KEY,
    uploaded    BIGINT NOT NULL DEFAULT 0,
    downloaded  BIGINT NOT NULL DEFAULT 0
);

-- One row per live session; the baseline against which the next cumulative value is diffed.
CREATE TABLE peer_session (
    user_id          BIGINT NOT NULL,
    torrent_id       BIGINT NOT NULL,
    session_key      BIGINT NOT NULL,             -- hash of peer_id: a new client process is a new session
    uploaded         BIGINT NOT NULL,
    downloaded       BIGINT NOT NULL,
    last_tracker_ts  BIGINT NOT NULL,
    PRIMARY KEY (user_id, torrent_id, session_key)
);
CREATE INDEX ix_peer_session_idle ON peer_session (last_tracker_ts);   -- purge sessions idle > 24 h
```

### In-memory model: Flyweight over packed primitives

```java
/** One peer is one long. No object, no reference, nothing for the collector to trace. */
final class PackedPeer {
    //  63..32 ipv4 | 31..16 port | 15..1 last-seen minute (mod 2^15) | 0 seeder
    static long pack(int ip, int port, int minute, boolean seeder) {
        return ((long) ip << 32) | ((long) (port & 0xFFFF) << 16)
             | ((long) (minute & 0x7FFF) << 1) | (seeder ? 1L : 0L);
    }
    static long    key(long p)    { return p >>> 16; }             // ip + port = identity
    static int     ip(long p)     { return (int) (p >>> 32); }
    static int     port(long p)   { return (int) (p >>> 16) & 0xFFFF; }
    static int     minute(long p) { return (int) (p >>> 1) & 0x7FFF; }
    static boolean seeder(long p) { return (p & 1L) != 0; }
    static boolean expired(long p, int nowMinute, int ttlMinutes) {
        return ((nowMinute - minute(p)) & 0x7FFF) > ttlMinutes;    // wrap-safe: 2^15 minutes = 22 days
    }
}

/** 20-byte info_hash as two longs and an int: one small object per torrent, not per peer. */
record InfoHash(long a, long b, int c) { }

/** Open-addressing hash set of packed peers. 0 means empty (port 0 is rejected, so 0 is never a peer). */
final class PeerSegment {
    private long[] slots = new long[8];
    private int size;

    /** @return the previous packed value for this ip:port, or 0 if the peer is new. */
    long upsert(long packed) {
        if ((size + 1) * 4 > slots.length * 3) rehash(slots.length << 1);
        long key = PackedPeer.key(packed);
        int mask = slots.length - 1;
        for (int i = mix(key) & mask; ; i = (i + 1) & mask) {
            long cur = slots[i];
            if (cur == 0) { slots[i] = packed; size++; return 0; }
            if (PackedPeer.key(cur) == key) { slots[i] = packed; return cur; }
        }
    }

    /** Copy up to `want` live peers as 6-byte compact entries, starting at a random slot. O(want), not O(size). */
    int sample(long selfKey, boolean skipSeeders, int want, int nowMinute, int ttl, int random, ByteBuf out) {
        int mask = slots.length - 1, written = 0;
        int probes = Math.min(slots.length, want * 8);             // bounded walk even when most slots are skipped
        for (int n = 0, i = random & mask; n < probes && written < want; n++, i = (i + 1) & mask) {
            long p = slots[i];
            if (p == 0 || PackedPeer.key(p) == selfKey) continue;
            if (skipSeeders && PackedPeer.seeder(p)) continue;     // a seeder has no use for other seeders
            if (PackedPeer.expired(p, nowMinute, ttl)) continue;   // lazy expiry; the sweeper reclaims the slot
            out.writeInt(PackedPeer.ip(p));
            out.writeShort(PackedPeer.port(p));
            written++;
        }
        return written;
    }
    // remove(key) with backward-shift deletion, rehash(n), sweep(nowMinute, ttl), copyLive(long[] scratch) omitted
    private static int mix(long k) { k *= 0x9E3779B97F4A7C15L; return (int) (k >>> 32); }
}

/** A swarm is 1..256 segments chosen by peer-key hash, so no single array is ever large. */
final class Swarm {
    private PeerSegment[] segments = { new PeerSegment() };   // grows 1 -> 16 -> 256 as the swarm grows
    int seeders, leechers;
    long completed;
    boolean dead;                                              // set by the sweeper when removed from the registry
    // announce(...), remove(...), sample(...) delegate to the segment for the peer key; all under synchronized(this)
}
```

Where the patterns are:

- **Flyweight.** A million logical "peer objects" exist without a million Java objects. All per-peer state is *extrinsic*: it lives in the array and is passed, as a `long`, into stateless static accessors. Shared *intrinsic* state (the torrent's identity, its counters, the user record in private mode, referenced by a 32-bit index in a second packed word) exists once and is shared by every peer that refers to it. This is the pattern applied for its original purpose: making an enormous number of fine-grained objects affordable.
- **Reactor.** Netty's event loop: one thread waits on `epoll` for readiness, then dispatches each ready channel to its handler pipeline synchronously. Handlers must return quickly because the same thread serves every other channel on that loop.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Network I/O | Netty with the native epoll transport, one `SO_REUSEPORT` UDP socket per event loop | Multi-core UDP; batched syscalls; pooled buffers | **One `DatagramChannel`**: a single socket is served by a single thread. **Blocking sockets + thread or virtual thread per datagram**: no blocking work to hide, so only overhead (J6). **Spring MVC / WebFlux on the datagram path**: abstraction cost per request with nothing gained |
| Peer state | On-heap segmented `long[]` | 8 bytes and zero objects per peer; GC-invisible bodies | **`Map<PeerKey, Peer>`**: about 250 bytes and 7 objects per peer (J3). **Off-heap slab**: viable, but adds manual memory management for no further GC benefit at this size (J5). **Redis**: 150M set members is 10 GB or more and a network round trip per announce; fine for a small tracker that wants stateless nodes, wrong at 250,000/s. **Database**: peers are soft state rewritten every 30 minutes; durability buys nothing |
| Restart safety | Fuzzy local snapshot every 5 min + warm standby fed by a best-effort replica stream | Fast restart and node-loss tolerance without a durable write path | **WAL of announces**: 83,000 fsync-worthy records/s to protect data that heals itself. **Nothing**: acceptable for public mode (clients re-announce), poor for small swarms during a rolling deploy |
| Durable data | PostgreSQL, off the request path | Registry and ratio totals need transactions and are small | Reading it per announce (J1) |
| Stats transport | Kafka, two producers with different guarantees | Decouples analytics and accounting from the tracker; replay | Synchronous database writes per announce; a single producer configuration for both lossy and durable data |
| Analytics store | Columnar store (ClickHouse or similar) fed from the sampled stream | Cheap rollups over billions of rows | PostgreSQL for raw events |
| Collector | G1 with a 6 GB heap (generational ZGC equally fine) | Live set is small and pointer-poor after the redesign; either works | Tuning the collector instead of fixing the data layout |
| Framework | Spring Boot for configuration, lifecycle, Actuator, Micrometer, and the off-path clients | Operability | Putting proxies, `@Transactional`, or bean lookups in the handler |

---

## 4. Production code and configuration

### 4.1 UDP server: one socket per core

Written against the Netty 4.1 API (class names differ in 4.2).

```java
@Component
class UdpTrackerServer implements SmartLifecycle {
    private final TrackerProperties props;
    private final AnnounceHandler handler;                 // @ChannelHandler.Sharable, stateless
    private EventLoopGroup group;
    private final List<Channel> channels = new ArrayList<>();
    private volatile boolean running;

    UdpTrackerServer(TrackerProperties props, AnnounceHandler handler) { this.props = props; this.handler = handler; }

    @Override public void start() {
        int loops = props.eventLoops();                    // = physical cores available to the container
        group = new EpollEventLoopGroup(loops, new DefaultThreadFactory("udp-tracker"));
        Bootstrap b = new Bootstrap()
                .group(group)
                .channel(EpollDatagramChannel.class)
                .option(EpollChannelOption.SO_REUSEPORT, true)       // N sockets on one port; kernel spreads by source
                .option(ChannelOption.SO_RCVBUF, 8 * 1024 * 1024)    // also raise net.core.rmem_max on the host
                .option(ChannelOption.ALLOCATOR, PooledByteBufAllocator.DEFAULT)
                .handler(handler);
        for (int i = 0; i < loops; i++) {
            channels.add(b.bind(props.udpPort()).syncUninterruptibly().channel());   // each bind lands on the next loop
        }
        running = true;
    }

    @Override public void stop() {                         // stop receiving first; the snapshot bean stops after us
        channels.forEach(ch -> ch.close().syncUninterruptibly());
        group.shutdownGracefully(0, 2, TimeUnit.SECONDS).syncUninterruptibly();
        running = false;
    }
    @Override public boolean isRunning() { return running; }
    @Override public int getPhase() { return Integer.MAX_VALUE; }    // start last, stop first
}
```

### 4.2 The handler: memory-only, allocation-light, never blocks

```java
@Component
@ChannelHandler.Sharable
class AnnounceHandler extends SimpleChannelInboundHandler<DatagramPacket> {
    private static final long PROTOCOL_ID = 0x41727101980L;
    private final ConnectionIds connectionIds;
    private final SwarmRegistry registry;
    private final LoadController load;                     // current interval, numwant cap, shed flags
    private final StatsSink stats;                         // non-blocking offer()
    private final MinuteClock clock;

    // constructor omitted

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket pkt) {
        ByteBuf in = pkt.content();
        if (in.readableBytes() < 16) return;
        long connectionId = in.readLong();
        int action = in.readInt();
        int txId = in.readInt();
        InetSocketAddress from = pkt.sender();

        switch (action) {
            case 0 -> { if (connectionId == PROTOCOL_ID) connect(ctx, from, txId); }
            case 1 -> { if (in.readableBytes() >= 82
                            && connectionIds.valid(connectionId, from.getAddress(), clock.seconds()))
                            announce(ctx, from, in, txId); }       // invalid id: drop silently, never reflect
            case 2 -> { /* scrape: three counters per info_hash */ }
            default -> { }
        }
    }

    private void connect(ChannelHandlerContext ctx, InetSocketAddress from, int txId) {
        ByteBuf out = ctx.alloc().directBuffer(16);
        out.writeInt(0).writeInt(txId).writeLong(connectionIds.issue(from.getAddress(), clock.seconds()));
        ctx.write(new DatagramPacket(out, from));                  // 16 bytes in, 16 bytes out: no amplification
    }

    private void announce(ChannelHandlerContext ctx, InetSocketAddress from, ByteBuf in, int txId) {
        InfoHash hash = new InfoHash(in.readLong(), in.readLong(), in.readInt());
        in.skipBytes(20);                                          // peer_id: not needed for compact responses
        long downloaded = in.readLong(), left = in.readLong(), uploaded = in.readLong();
        int event = in.readInt();
        in.skipBytes(8);                                           // ip (ignored: use the packet source) and key
        int want = load.clampWant(in.readInt(), left == 0);        // seeders get 0 peers under load
        int port = in.readUnsignedShort();
        if (port == 0 || !(from.getAddress() instanceof Inet4Address)) return;   // IPv6 table omitted here

        int ip = ByteBuffer.wrap(from.getAddress().getAddress()).getInt();
        int now = clock.minute();
        boolean seeder = left == 0;
        long packed = PackedPeer.pack(ip, port, now, seeder);

        ByteBuf out = ctx.alloc().directBuffer(20 + 6 * want);
        out.writeInt(1).writeInt(txId).writeInt(load.jitteredInterval()).writeInt(0).writeInt(0);

        Swarm swarm;
        while (true) {
            swarm = registry.getOrCreate(hash);
            synchronized (swarm) {                                 // bounded, memory-only, sub-microsecond
                if (swarm.dead) continue;                          // lost a race with the sweeper; fetch again
                if (event == 3) swarm.remove(PackedPeer.key(packed));
                else            swarm.announce(packed, event == 1);
                swarm.sample(PackedPeer.key(packed), seeder, want, now, load.ttlMinutes(),
                             ThreadLocalRandom.current().nextInt(), out);
                out.setInt(12, swarm.leechers).setInt(16, swarm.seeders);
                break;
            }
        }
        ctx.write(new DatagramPacket(out, from));

        stats.record(hash, ip, port, uploaded, downloaded, left, event);  // sampled or private only; drops when full
    }

    @Override public void channelReadComplete(ChannelHandlerContext ctx) { ctx.flush(); }   // one flush per read batch
}
```

### 4.3 Stateless connection ids

```java
/** connection_id = first 8 bytes of HMAC(secret, client ip || minute bucket). Any node can verify; nothing is stored. */
final class ConnectionIds {
    private final SecretKeySpec current, previous;                 // rotate with overlap; shared by all nodes
    private final FastThreadLocal<Mac[]> macs = new FastThreadLocal<>() {
        @Override protected Mac[] initialValue() throws Exception {  // Mac is not thread-safe: one pair per event loop
            return new Mac[] { init(current), init(previous) };
        }
    };

    ConnectionIds(byte[] currentSecret, byte[] previousSecret) {
        this.current = new SecretKeySpec(currentSecret, "HmacSHA256");
        this.previous = new SecretKeySpec(previousSecret, "HmacSHA256");
    }

    long issue(InetAddress ip, long nowSeconds) { return compute(macs.get()[0], ip, nowSeconds / 60); }

    boolean valid(long id, InetAddress ip, long nowSeconds) {
        long bucket = nowSeconds / 60;                             // accept this minute and the last: valid 1-2 minutes
        for (Mac mac : macs.get()) {
            if (id == compute(mac, ip, bucket) || id == compute(mac, ip, bucket - 1)) return true;
        }
        return false;
    }

    private static long compute(Mac mac, InetAddress ip, long bucket) {
        mac.update(ip.getAddress());
        mac.update(ByteBuffer.allocate(8).putLong(bucket).array());
        return ByteBuffer.wrap(mac.doFinal()).getLong();
    }
    private static Mac init(SecretKeySpec key) throws Exception {
        Mac m = Mac.getInstance("HmacSHA256"); m.init(key); return m;
    }
}
```

### 4.4 Stats path: the event loop only ever calls `offer()`

```java
final class StatsSink {
    private final BlockingQueue<AnnounceStat> lossy   = new ArrayBlockingQueue<>(200_000);
    private final BlockingQueue<AnnounceStat> durable = new ArrayBlockingQueue<>(1_000_000);
    private final Counter droppedLossy, droppedDurable;            // Micrometer
    // constructor omitted

    /** Called on event loops for every announce; builds a record only for private or sampled (1%) announces. */
    void record(InfoHash hash, int ip, int port, long uploaded, long downloaded, long left, int event) {
        // passkey/user resolution and the sampling decision omitted
        // if (isPrivate || sampled) offer(new AnnounceStat(...));
    }

    /** offer() returns immediately; it never waits for space. */
    private void offer(AnnounceStat s) {
        boolean terminal = s.event() == 1 || s.event() == 3;       // completed, stopped
        if (terminal && s.isPrivate()) { if (!durable.offer(s)) droppedDurable.increment(); }   // page on this
        else                           { if (!lossy.offer(s))   droppedLossy.increment(); }
    }
}

/** One per queue, on its own platform thread. Blocking here is harmless: it only fills the queue. */
final class StatsPublisher implements Runnable {
    private final BlockingQueue<AnnounceStat> queue;
    private final Producer<Long, byte[]> producer;
    private final String topic;
    private final Counter sendFailures;
    // constructor omitted

    @Override public void run() {
        List<AnnounceStat> batch = new ArrayList<>(1_000);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                batch.add(queue.take());
                queue.drainTo(batch, 999);
                for (AnnounceStat s : batch) {
                    try {
                        producer.send(new ProducerRecord<>(topic, s.kafkaKey(), s.encode()),
                                      (meta, ex) -> { if (ex != null) sendFailures.increment(); });
                    } catch (KafkaException e) {                   // buffer full / no metadata within max.block.ms
                        sendFailures.increment();
                    }
                }
                batch.clear();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
```

Producer settings (plain Kafka client properties):

```properties
# --- lossy: sampled telemetry and periodic cumulative announces ---
acks=1
enable.idempotence=false
retries=0
max.block.ms=100
request.timeout.ms=5000
delivery.timeout.ms=10000
linger.ms=50
batch.size=262144
buffer.memory=67108864
compression.type=lz4

# --- durable: terminal events (stopped, completed) for private torrents ---
acks=all
enable.idempotence=true
max.block.ms=1000
delivery.timeout.ms=120000
linger.ms=20
compression.type=lz4
```

### 4.5 Ratio consumer: idempotent by construction

```java
@Component
class RatioProjector {
    private final PeerSessionRepository sessions;
    private final UserStatsRepository userStats;

    /** One Kafka batch = one transaction. Offsets are committed after it; a replay computes zero deltas. */
    @Transactional
    public void apply(List<AnnounceStat> batch) {
        Map<SessionId, SessionRow> known = sessions.findAll(batch.stream().map(AnnounceStat::sessionId).distinct().toList());
        Map<Long, long[]> perUser = new TreeMap<>();               // sorted by user_id: one consistent lock order

        for (AnnounceStat s : batch) {                             // batch order = partition order
            SessionRow prev = known.get(s.sessionId());
            if (prev != null && s.trackerTs() <= prev.lastTrackerTs()) continue;        // duplicate or out of order
            boolean reset = prev == null || s.event() == 2                              // started
                         || s.uploaded() < prev.uploaded() || s.downloaded() < prev.downloaded();
            long up   = reset ? s.uploaded()   : s.uploaded()   - prev.uploaded();
            long down = reset ? s.downloaded() : s.downloaded() - prev.downloaded();
            long[] d = perUser.computeIfAbsent(s.userId(), k -> new long[2]);
            d[0] += up; d[1] += down;
            known.put(s.sessionId(), SessionRow.from(s));
        }
        sessions.upsertAll(known.values());                        // batched INSERT ... ON CONFLICT DO UPDATE
        userStats.addAll(perUser);                                 // one statement, rows in user_id order
    }
}
```

```sql
-- userStats.addAll: one round trip, deterministic lock order
UPDATE user_stats u
   SET uploaded = u.uploaded + d.up, downloaded = u.downloaded + d.down
  FROM (SELECT * FROM unnest(:userIds::bigint[], :ups::bigint[], :downs::bigint[]) AS t(user_id, up, down)
        ORDER BY user_id) d
 WHERE u.user_id = d.user_id;
```

JVM: `-Xms6g -Xmx6g -XX:+UseG1GC -XX:+AlwaysPreTouch -Xlog:gc*,safepoint:file=/var/log/gc.log:time,uptime:filecount=5,filesize=50m`.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Partitioning and routing

**Why co-location matters.** A tracker's only value is introducing peers of the same torrent to each other. If node X holds peers {a, b} and node Y holds {c} for the same torrent, c never learns about a or b. For large swarms a random third of the swarm is still a useful answer; for the typical swarm of two to five peers it is the difference between a working download and none. DNS round robin with independent state fragments every small swarm by the number of nodes.

**Routing design.**
- Ownership is by rendezvous (or consistent) hashing of `info_hash` over the live node set, so a membership change moves only about 1/N of torrents.
- Clients reach one shared service address. A plain L4 balancer hashes the 5-tuple and cannot see the `info_hash`, so the receiving node does the second step: if it is not the owner it forwards the datagram one hop. Because every node holds the service address, the owner can reply to the client directly (direct server return); where the network does not allow that, the receiver relays the reply, since clients and NATs expect the answer from the address they sent to.
- The **connect** packet has no `info_hash` and is answered by whichever node receives it. The **announce** may land elsewhere. Therefore the connection id cannot be a row in one node's table; it must be verifiable by any node: an HMAC over the client IP and a time bucket with a shared secret (section 4.3).
- Staff aside: the `info_hash` sits at a fixed offset (bytes 16–35) of the announce payload, so an XDP/eBPF program on the load balancer can hash it and remove the forwarding hop. Worth doing only once the hop shows up in a profile.

**Is partitioning needed at all?** The whole packed state is about 4.5 GB (J4) and would fit on one machine. Partitioning is there for bandwidth (close to 1 Gbit/s at peak), CPU, and failure isolation. Six nodes at peak carry about 42,000 announces/s each; with two down, four carry 62,000 each.

#### A2. The giant swarm

Announce rate: 2,000,000 / 1,800 s = about 1,100/s, which is 0.4% of peak load and half a megabyte per second of bandwidth. Rate is not the problem. These are:

1. **Peer selection.** The naive `new ArrayList<>(peers); Collections.shuffle(...)` copies 2 million entries per announce: 1,100/s x 16 MB = about 17 GB/s of allocation and tens of milliseconds per request, on an event loop. Selection must be O(`numwant`): pick a random segment and a random start slot and walk forward (section 2). The result is a contiguous run of a hash table, which is not perfectly uniform but is unbiased across requests because the start is random and placement is by hash.
2. **Large contiguous arrays.** A single open-addressing table for 2 million peers is 32 MB. Growing it copies 16 MB under the lock (about 10 ms during which every announce to this torrent, from every event loop, waits), and in G1 arrays of half a region or more are humongous (see topic 01, J7). Splitting a swarm into up to 256 segments keeps every array around 100 KB and every critical section in microseconds.
3. **Who receives what.** A seeder gains nothing from a list of seeders. Skip seeders when the requester is one, with a bounded probe count so a 95%-seeder swarm does not turn the walk into a scan. Under load, give seeders zero peers (A5).
4. **Scrape and counts.** Maintained as counters on upsert/remove; never computed by iterating.
5. **Downstream.** The stats stream, if keyed by `info_hash`, gets a hot partition (K6).

With those, an announce on the 2-million-peer torrent costs the same few hundred nanoseconds as on a 3-peer torrent.

#### A3. Single points of failure and soft state

**Without a warm replica.** Ownership of the dead node's torrents moves to other nodes, which start with empty swarms for them. A peer that announces in the first minute receives an empty or tiny list. Peers already connected to each other are unaffected: the tracker is not in the data path. The swarm table refills as each peer's 30-minute timer fires, so it is half rebuilt after 15 minutes and complete after 30. The pain is concentrated on *new* joiners of *small* swarms during that window, and they will not ask again for a full interval unless you tell them to (A7).

**With a warm replica.** Each node streams its upserts, batched and best-effort, to the next node on the ring. On failure that node already holds a copy that is at most a second or two behind and takes over ownership. Clients notice a retransmission (15 s under BEP 15 if their packet was lost) and nothing else.

**What softens the blow outside the service:** multiple trackers per torrent (announce tiers), the DHT, and peer exchange between connected peers. In public mode these mean a tracker outage degrades discovery rather than stopping it. Private torrents disable DHT and peer exchange, so the tracker matters more there.

**Consequence for spend:** peer state is reconstructible from its own inputs within one interval. That justifies a cheap replica stream and a local snapshot and rules out anything with a per-announce durability cost.

#### A4. Consistency versus availability

| Data | Staleness or loss costs | Guarantee to pay for |
|---|---|---|
| Peer lists | A dead peer in the list costs the client one failed connection attempt; a missing peer delays discovery by up to one interval | Available, eventually accurate. No durability |
| Seeder/leecher counts | Cosmetic; used for sorting search results | Approximate |
| Completed count | Mostly cosmetic; losing a few minutes of increments is invisible | In memory, flushed periodically |
| Passkey validity | A disabled user keeps announcing for the refresh lag (seconds to a minute); a new user is rejected for the same lag | In-memory copy with bounded staleness; fail closed for unknown passkeys |
| Ratio accounting | Users are rewarded and banned on it. Double counting is unacceptable; small bounded under-counting is tolerable and must be explainable | Idempotent, at-least-once for terminal events, self-healing for periodic ones (K3, K5) |

The tracker itself is firmly an availability-first system; only the accounting derived from it needs care, and that care is exercised downstream, not on the request path.

#### A5. The tracker controls its own load

Load is roughly `peers / interval` requests per second and `requests x response size` in bandwidth. Both terms are set by fields the tracker itself returns.

| Lever | Effect | Takes effect |
|---|---|---|
| Cap `numwant` (50 to 25) | Response 320 to 170 bytes; total per announce 474 to 324 bytes: about 32% less bandwidth | Immediately |
| Give seeders zero peers | Seeder responses shrink to 20 bytes; if 60% of announces are from seeders, bandwidth falls by roughly a third again | Immediately |
| Refuse or rate-limit scrape | Removes 10,000 requests/s | Immediately |
| Raise `interval` (1,800 to 3,600 s) | Halves the announce rate | Gradually: a client adopts the new interval at its *next* announce, so the full effect arrives after one *old* interval (30 minutes) |
| Shed: drop a fraction of datagrams without replying | Clients retransmit after 15 s; buys time only | Immediately, at the cost of retries |

**The trap:** the peer TTL must stay comfortably above the interval. With a 45-minute TTL and a new 60-minute interval, every peer expires a quarter of an hour before it next announces; swarms appear to lose a quarter of their members at any moment and small swarms flap in and out of existence. Raise the TTL first (memory is unchanged: the same population is stored for longer between refreshes), then the interval. Also add jitter to the returned interval so clients that joined together do not stay synchronised, and remember that some clients ignore the interval, so keep per-IP rate limits.

For the 2x week: seeder suppression and a `numwant` of 30 immediately, TTL then interval to 2,700 s over the next hour. That roughly cancels the doubling without hardware.

#### A6. Abuse

**(a) Amplification.** If a tracker answered announces from any source, an attacker would send a 98-byte announce with a forged source IP and `num_want = 200`; the tracker would send 20 + 6 x 200 = 1,220 bytes to the victim: about 12 times the request, or roughly 10 times counting headers. Thousands of open trackers make that a useful reflector.

The connect handshake removes it: the connect response (16 bytes for a 16-byte request, no gain) carries a connection id, and only a host that actually receives packets at the claimed address can learn it. An announce without a valid id is dropped silently; replying with an error would itself be a (non-amplified) reflection.

Stateless id: `first8(HMAC-SHA256(secret, client_ip || minute_bucket))`, accepted for the current and previous bucket, which matches the protocol's expectation that an id lives a minute or two. Bind the IP, not the port, because NAT mappings can change the source port between packets. The secret is shared by all nodes and rotated with an overlap window (accept current and previous secret). No table, no memory an attacker can fill, and any node can verify. Add a per-source-prefix rate limit on connects, because connect floods still cost CPU.

**(b) The `ip` parameter.** Ignore it and use the packet's source address (optionally honouring it only when the source is a private-range address on a LAN deployment). Otherwise an attacker registers a victim's address in popular swarms and thousands of clients open TCP connections to it: the swarm becomes the DDoS. Related hygiene: cap entries per source IP per torrent and overall, so one host cannot fill tables with fabricated ports.

#### A7. [Staff] Cold start and deploys

**Traffic on return.** During the outage clients were retrying with exponential backoff (BEP 15 specifies 15 x 2^n seconds), so attempts are spread, but every client is overdue. In the first minutes the announce rate is several times normal, and since all connection ids have expired each UDP announce is preceded by a connect, doubling packets. Protect the recovery: start with a reduced `numwant`, shed above a fixed rate, and let the kernel queue rather than the heap absorb bursts.

**Swarm state.** A 40-minute outage is longer than the 45-minute TTL minus the snapshot age, so by strict rules a snapshot is almost entirely expired. Two observations rescue it. First, most of those peers are still alive (sessions last hours), so loading the snapshot with a **probation TTL** (serve entries for, say, ten more minutes unless refreshed) gives early announcers useful lists; a few dead entries cost clients a failed connection each. Second, a client that receives an empty list will not ask again for 30 minutes, which strands exactly the peers that arrived first. During warm-up return a **short interval** (2–5 minutes, jittered) for torrents whose swarm is still filling, and the normal interval once it is populated. That deliberately trades load for convergence, so it must sit behind the same admission control.

**Weekly deploys.** One node at a time:
1. Announce the node as leaving; its hash range moves to the standby that already mirrors it.
2. The node stops reading sockets, writes a final snapshot (about a quarter of a gigabyte per node: under a second), and exits.
3. The new process loads the snapshot (validating checksums), asks the standby for upserts it missed, and rejoins.

Connection ids survive because they are stateless. Datagrams lost in the gap are retransmitted by clients. Things that make this dependable: a versioned snapshot format with a CI test that build N+1 loads build N's file, a pre-warm step before the node takes traffic so the first requests do not run in the interpreter (see topic 07 for JIT warm-up), and a rollout that halts automatically if drop counters or empty-response ratios rise.

### Java, Spring Boot, and concurrency

#### J1. Blocking the event loop

**Incident 1 (cold cache).** An event loop is one thread serving every packet on its socket. A JDBC call parks that thread for the query's duration. At 2 ms per lookup one loop completes at most 500 lookups per second, and *nothing else* on that loop runs in between. Sixteen loops: at most 8,000 requests/s in total while the cache is cold, against 83,000–250,000/s arriving. Public announces suffer equally because they queue behind private ones on the same loop. Add the pool: sixteen threads contending for JDBC connections may also wait on the pool (topic 01, J1).

**Incident 2 (slow database).** At 200 ms per lookup: 16 / 0.2 = 80 requests/s across the whole process whenever misses are present. Even a 1% miss rate means each loop hits a 200 ms stall every hundred packets. CPU is idle because the threads are waiting on a socket read from the database.

**Where the packets go.** UDP has no backpressure. Datagrams accumulate in each socket's receive buffer, and when it is full the kernel discards them. Proof: `UdpRcvbufErrors` in `/proc/net/snmp` (shown by `netstat -su` as receive buffer errors) climbing. In the JVM: thread dumps showing `udp-tracker-*` threads inside JDBC socket reads, and the event loops' pending-task counts and per-request processing-time histograms rising. Clients time out and retransmit after 15 s, which adds load.

**The fix.** Never run blocking code on the loop. On a miss, either reject immediately and load asynchronously (an async cache whose loader runs on a separate bounded executor), or hand the request to a bounded offload executor and shed when its queue is full. Netty lets you attach a handler to a separate `EventExecutorGroup`, but its queue is unbounded by default, which converts a stall into an out-of-memory error; bound it.

**The better fix.** Remove the miss. Five million users at 16 bytes of passkey plus an id and a flag is under 200 MB in a primitive open-addressing table. Load all of it at startup, refresh incrementally every few seconds with `WHERE updated_at > :last` (or from a change stream) on a background thread, and treat "not in the table" as "invalid". The request path now has no I/O at all and the database can be down for an hour without the tracker noticing.

**Random passkeys.** With the cache-plus-async-load design, each fabricated passkey is a miss and a database query: the attacker turns your offload pool and database into the bottleneck (negative caching helps only if keys repeat). With the full in-memory table a fabricated passkey costs one failed hash probe.

#### J2. Hidden blockers

| Blocker | Why it blocks | How you notice |
|---|---|---|
| `producer.send()` | Waits up to `max.block.ms` for metadata or buffer space (K4) | Loop threads parked inside the producer in a thread dump |
| Synchronous logging | A console or file appender writes under a lock; a slow disk or a full stdout pipe stalls every logging thread | Threads blocked on the appender's lock; latency correlates with log volume |
| DNS | `InetAddress.getByName`, `getHostName()` or `InetSocketAddress` constructed from a hostname resolve synchronously; reverse lookups can take seconds | Threads in the resolver; latency spikes for specific sources |
| Waiting on a future | `future.get()`, `CompletableFuture.join()`, `Mono.block()` | Thread dumps; BlockHound |
| Lock held by a slow thread | The sweeper or snapshot thread holds a swarm's monitor while doing I/O or a multi-millisecond copy | Loop threads `BLOCKED` on a monitor |
| Large synchronous work | Iterating a whole swarm, bencoding a huge scrape, building big strings | CPU-bound loop threads, long single-request times |
| File I/O and page faults | Reading a file per request, or touching memory-mapped data that is not in the page cache | I/O wait on loop threads |
| Blocking on a full queue | `put()` instead of `offer()` on a bounded queue | Threads parked in `put` |
| `Thread.sleep`, rate limiters that sleep | Self-explanatory | Thread dumps |

A stop-the-world GC pause is not blocking in this sense, but its effect on the socket buffers is identical (J3).

**Tooling.** BlockHound instruments known blocking JDK methods and throws when they run on threads marked non-blocking; Netty and Reactor both provide integrations for it, so it can run in the test suite. In production: a watchdog that schedules a no-op task on every loop each 100 ms and records how late it ran, per-loop pending-task gauges, and periodic thread dumps or JFR.

**`sync()` on your own loop.** The future can only complete by running on the very thread that is waiting for it: a self-deadlock. Netty detects the case and throws `BlockingOperationException` from `sync()`/`await()` when called on the channel's own event loop. Use listeners (`addListener`) instead.

The same rule applies to the HTTP announce path whether it is raw Netty or WebFlux: a JDBC call or `@Transactional` method inside a reactive handler blocks an event loop exactly as above.

#### J3. GC collapse

**Per peer (64-bit JVM, compressed references):**

| Object | Approximate bytes |
|---|---|
| `Peer` (header, two references, four longs, boolean) | 56 |
| `byte[20]` peer id | 40 |
| `InetSocketAddress` and its holder, `Inet4Address` and its holder | about 100 |
| `PeerKey` | 24–32 |
| Map node | 32 |
| **Total** | **about 250 bytes, 7–8 objects** |

150 million peers: about 37 GB and over a billion objects, plus table arrays. Above roughly 32 GB the JVM can no longer use compressed 32-bit references (with default alignment), so every reference doubles to 8 bytes and the same data needs 45–50 GB. The step from a 31 GB heap to a 48 GB heap buys far less than it appears to.

**Why this is close to a worst case.**
1. **Object count.** Marking cost is proportional to live objects and references, not bytes. A billion pointer-linked objects makes each concurrent cycle take most of a minute and consume several cores, and the heap must have enough free space to survive that minute of allocation.
2. **Medium lifetimes.** Generational collectors assume objects die young or live forever. A peer lives 45 minutes to a few hours: long enough to be promoted, short enough to die soon after. Garbage is therefore produced *in the old generation* at the churn rate and can only be reclaimed by a full marking cycle followed by mixed collections that must copy the survivors of sparsely populated regions.
3. **Old-to-young references.** Each announce that replaces a `Peer` or its address stores a reference to a new young object into an old map node. Every such store dirties a card and adds remembered-set work to every young collection, which is why even "young" pauses grow with total heap activity.
4. **Failure mode.** When the concurrent cycle cannot finish before the heap fills, or evacuation finds no free regions, G1 falls back to a full collection of the entire heap: a stop-the-world pause over 48 GB of pointer-dense data that runs for a minute or more.

**ZGC?** Generational ZGC would bring pauses down to around a millisecond regardless of heap size, so the freezes stop. You would still pay for: concurrent marking of a billion objects (cores, permanently), considerably more memory headroom, no compressed references at all (so the live set is the 50 GB figure, and resident memory well beyond it), and allocation stalls if the collector falls behind. It converts an outage into a large bill. The data fits in 4–5 GB when laid out properly; fix the layout, then any collector works.

**Packets during a pause.** Each socket has an 8 MB receive buffer. The kernel charges a small datagram considerably more than its payload (on the order of a kilobyte of buffer accounting each), so sixteen sockets hold very roughly 100,000–150,000 datagrams: about half a second at 250,000/s.
- 400 ms pause: absorbed, just. Clients see a latency spike, no loss.
- 60 s pause: about 59.5 s x 250,000 = some 15 million datagrams discarded. Clients retransmit at 15 s and 45 s into the pause (both lost), then again later; connection ids issued before the pause have expired, so the recovery burst arrives as connect-then-announce pairs.

#### J4. Flyweight and data layout

**What a compact response needs per peer:** IPv4 address (4 bytes) and port (2 bytes). Nothing else is ever sent. Per-peer state the tracker needs for itself: a last-seen time for expiry and one bit for seeder versus leecher (for counts and for filtering). The `peer_id` is not needed (identity is `ip:port`; compact responses omit it). The transfer counters are not needed in memory at all: they are passed straight through to the stats stream. Last-seen can be coarsened from milliseconds (8 bytes) to minutes modulo 2^15 (15 bits), which is ample for a 45-minute TTL.

**Encoding:** 32 + 16 + 15 + 1 = 64 bits, one `long` (section 2). IPv6 peers go in a separate table with three longs per entry; private-mode peers carry a second word with a 32-bit user index.

**Structure:** `registry: InfoHash -> Swarm`; a `Swarm` owns 1 to 256 `PeerSegment`s; a segment is an open-addressing `long[]` with linear probing at up to 75% load.

**Memory:**
- Peers: 150M x 8 bytes / about 0.6 average load = about 2 GB.
- Torrent directory: 15M x (map node 32 + `InfoHash` 32 + `Swarm` about 40 + segment object and smallest array about 70) = about 2.6 GB and 75 million objects, all long-lived and rarely changing.
- Total about 4.5 GB, against 37–50 GB, and the object count falls from over a billion to under a hundred million. Divided over six nodes with a standby copy each, a node holds about 1.5 GB live.

**Flyweight:** see section 2. Extrinsic state is the packed word; the accessor code is the shared, stateless flyweight; torrent- and user-level data is the intrinsic state shared by all peers that reference it.

**Expiry without timers.** Two mechanisms:
- *Lazy:* `sample` skips entries whose minute stamp is older than the TTL, so a stale peer is never returned even before it is reclaimed.
- *Sweeper:* a background thread walks the registry continuously, one segment at a time under that swarm's lock, removing expired entries and shrinking or deleting empty structures. One full pass per few minutes touches about 2 GB of sequential memory: around a second of CPU spread thinly. No per-peer timer objects (which would reintroduce 150 million objects), no pause.

**Small swarms.** With an average of ten peers and a median nearer two, the per-torrent overhead (about 175 bytes) exceeds the peer data (16–80 bytes). That is why the directory is the larger half of the heap. Options, in order of effort: start segments at 4–8 slots instead of a default 16; keep one or two peers inline in the `Swarm` object as plain `long` fields and allocate an array only on the third; and, if it ever matters, move the directory itself into parallel primitive arrays (three arrays for the key, one for an index into a slab). At 4.5 GB total, the first two are enough.

#### J5. Off-heap

**Still necessary?** No. The collector's cost depends on how many objects and references it must trace. A `long[]` contains no references: the collector marks its header and never looks at the body. A compacting collector may copy it, which is a memory copy, and G1 does not move humongous arrays at all. After J4 the heap holds under a hundred million long-lived objects, which any modern collector handles with millisecond-scale pauses. Moving the bytes off-heap would remove almost none of the remaining GC work.

| Option | For | Against |
|---|---|---|
| Primitive arrays on heap | Bounds-checked, visible in heap dumps, sized by `-Xmx`, no lifecycle management | Counted in the heap; very large single arrays are awkward (humongous, 2^31 element limit) |
| Direct `ByteBuffer` | Outside the heap; can be memory-mapped for persistence | 2 GB limit per buffer; deallocation tied to GC of the buffer object unless you manage it; `int` indexing |
| Foreign memory API (`MemorySegment`, `Arena`) | Deterministic free, 64-bit addressing, bounds and liveness checks; mmap support | Final in JDK 22; on Java 21 it is a preview API and needs `--enable-preview`, which is a hard sell in production |
| Off-heap map library | Ready-made, optionally persisted and shared between processes | Another dependency with its own tuning and failure modes; generic entry overhead is larger than a hand-packed word |

**New failure modes.**
- Leaks that no heap dump shows: the heap looks healthy while resident memory grows until the container is OOM-killed with no Java exception. (Netty's pooled direct buffers are the classic case; see topic 08.)
- With raw `Unsafe`-style access, use-after-free and out-of-bounds writes corrupt memory silently or crash the JVM with a segmentation fault instead of throwing. `MemorySegment` restores exceptions for both.
- Limits are split: `-XX:MaxDirectMemorySize` governs direct byte buffers but not every native allocation path, so the container limit must cover heap + direct + metaspace + thread stacks + native allocations, with headroom.

**Observability.** Native Memory Tracking (`-XX:NativeMemoryTracking=summary`, read with `jcmd <pid> VM.native_memory`), the direct and mapped `BufferPoolMXBean`s, Netty's allocator metrics, and an alert on resident set size minus heap.

**When off-heap is the right call:** the state would otherwise push the heap far past 32 GB on one process; you want the state memory-mapped so a restart is instant; or several processes must share it. None applies here.

#### J6. Reactor and the threading model

**Reactor in Netty.** Each event loop is one thread running: wait on the selector (`epoll_wait`) for readiness events, read from each ready channel, run the channel's handler pipeline synchronously, run queued tasks, repeat. A channel is bound to one loop for its lifetime, so its handlers are effectively single-threaded and need no synchronisation for per-channel state. The whole model depends on handlers returning quickly.

**UDP and cores.** A TCP server has many sockets that spread naturally over loops. A UDP server has one socket, one channel, one loop: one core does all the receive work regardless of how many loops exist. To scale, bind N sockets to the same port with `SO_REUSEPORT` (available through Netty's native epoll transport on Linux) and let the kernel distribute datagrams by source hash; each socket gets its own loop. The native transport can also batch receives and sends into fewer system calls, which matters at hundreds of thousands of packets per second.

**Sharing swarm state.**

| Approach | Behaviour |
|---|---|
| Global lock | Serialises the process; one core of throughput |
| Hand off to an owning thread by `hash(info_hash)` | No locks and good cache locality, but two cross-thread hand-offs per request (there and back), queueing delay, and uneven load when one partition is hot |
| Lock per swarm (or striped) | Critical section of a few hundred nanoseconds; two requests for the same swarm rarely coincide. Even the 2-million-peer swarm at 1,100 announces/s is busy about 0.03% of the time |

Chosen: the swarm's own monitor. **Is that blocking?** A lock is acceptable on an event loop when the critical section is memory-only, bounded, and short enough that waiting for it is cheaper than a context switch; and when *every* holder obeys that, including background threads. The line is crossed by I/O under the lock, unbounded work under the lock (rehashing a 32 MB table, copying a whole swarm for a snapshot), or a holder that can be descheduled for long (a CPU-throttled container can freeze a lock holder for tens of milliseconds, with every loop queued behind it). That is the real reason for segmenting large swarms: it bounds what any holder can do.

**Virtual threads instead.** A virtual thread per datagram helps when handling a request involves blocking that you would otherwise have to write as callbacks. Here handling a request is about a microsecond of memory access with no blocking at all. Blocking `receive()` calls on one socket are still serialised on that socket; each datagram would additionally cost a virtual-thread creation and scheduling hop, at 250,000 per second. There is nothing for virtual threads to improve and measurable overhead to add. They fit the off-path work well: registry refresh, admin endpoints, snapshot upload. (Pinning caveats on JDK 21 are covered in topic 06.)

**Spring Boot's place.** Configuration binding, bean wiring at startup, lifecycle ordering (`SmartLifecycle`: stop sockets, then snapshot, then exit), Actuator and Micrometer on a separate management port, scheduled background jobs, and the JDBC and Kafka clients used off the request path. Not in the datagram path: no AOP proxies, no `@Transactional`, no bean lookups or request-scoped objects, no MVC or WebFlux abstractions. The handler is a plain object constructed once.

### Database, transactions, and Kafka

#### K1. What is durable?

| Data | Home | Reason |
|---|---|---|
| Peer lists | Memory + local snapshot + warm standby | Rewritten in full every 30 minutes by the clients themselves; a durable write per announce (83,000/s) would protect data that expires in 45 minutes |
| Torrent registry, users, passkeys | PostgreSQL, mirrored fully in tracker memory | Small, changes rarely, must survive everything, needs constraints; the mirror keeps it off the request path |
| Completed counts | Memory, flushed to PostgreSQL every minute | Losing a minute of increments is invisible |
| Ratio totals | PostgreSQL, written only by the ratio consumer | Users are judged on it; needs transactions and idempotent updates |
| Live session baselines (`peer_session`) | PostgreSQL (or the consumer's local state store) | Needed to turn cumulative counters into deltas exactly once |

**Why not Redis or a database for peers, with stateless trackers?** It is a legitimate design for a small tracker and makes deploys trivial. At this scale it fails on arithmetic: every announce becomes at least one network round trip plus a server-side random sample, 250,000 times a second; generic set encodings cost several times the 8 bytes per peer; and the store becomes the thing that needs sharding, replication and snapshots, which is the problem you already had, now with a network hop in front of it. A relational database is worse still: every row would be rewritten every 30 minutes, an update workload that generates bloat and WAL in proportion to nothing of lasting value.

#### K2. Snapshotting without `fork`

**Design.** A dedicated thread walks the registry. For each segment of each swarm: take the swarm's monitor, copy the live entries into a preallocated scratch array, release, then append `[info_hash][count][packed peers...]` to a buffered file channel. A segment is at most about 100 KB, so the copy holds the lock for microseconds; all disk I/O happens after the lock is released. The whole state is about 1.5 GB of sequential output per fleet (a few hundred megabytes per node), written in seconds on local NVMe. Pace the walk so it does not compete with request processing for memory bandwidth.

**Consistency.** The result is a *fuzzy* snapshot: segment 1 is captured a few seconds before segment 1,000,000. That is fine because there is no invariant spanning swarms or even spanning segments of one swarm; each entry is independently valid and carries its own last-seen stamp. Point-in-time consistency would require stopping the world or copy-on-write structures and would buy nothing. The seeder/leecher counters are recomputed on load rather than trusted.

**Crash and corruption safety.**
- Write to `snapshot.tmp`, `force()` the channel, then atomically rename over `snapshot.dat` (and sync the directory). A crash mid-write leaves the previous snapshot intact.
- Header with magic number, format version and creation minute; a CRC per block of segments. On load, a bad block is skipped, not fatal: missing peers re-announce.
- Keep the previous file as a fallback. Refuse (or apply probation, A7) if the snapshot is older than the TTL.

**Staleness after restart** (5-minute-old snapshot, 1 minute down, 30-minute interval, 45-minute TTL):
- Peers that announced in the last 6 minutes have a slightly old last-seen stamp: harmless, refreshed at their next announce.
- Peers that *first* joined in those 6 minutes are missing: 6/30 = at most a fifth of an interval's worth of new arrivals, typically a small percentage of the population. They reappear at their next announce (within 30 minutes), or immediately via the standby's catch-up.
- Peers that sent `stopped` in those 6 minutes are still listed: they expire by TTL; each costs clients one failed connection.
- Net: a few percent wrong, converging to zero within one interval with no action.

**Why not a WAL.** A write-ahead log makes sense when the log is the only copy of information that cannot be regenerated. Here the clients are a continuously replaying log with a 30-minute period. A WAL of 83,000 records/s would cost sequential I/O and fsync policy decisions, need compaction, and take longer to replay than the data takes to heal by itself.

#### K3. Ratio accounting from cumulative counters

**Why cumulative is a gift.** A delta stream ("this peer uploaded 5 MB more") must be delivered exactly once: a lost message under-counts permanently and a duplicate over-counts permanently. A cumulative stream ("this session has uploaded 735 MB so far") is a *state* stream: the latest value supersedes all earlier ones. The consumer derives the delta itself against the last value it recorded. A lost message is healed by the next one, which carries everything the lost one did. A duplicate produces a delta of zero. This is the same principle as carrying a snapshot and version in events (topic 01, K4), handed to you by the protocol.

**Consumer rules** (section 4.5), per `(user, torrent, session)`:
1. If the record's tracker timestamp is not newer than the stored one: ignore (duplicate or out-of-order).
2. If there is no stored row, the event is `started`, or a counter went down: treat as a new session and credit the cumulative value from zero.
3. Otherwise credit `new - stored`.
4. Upsert the session row and add the per-user sum to `user_stats` in the same transaction; commit offsets afterwards. A replay after a crash finds the stored values already advanced and credits nothing.

**The three cases.**
- *Client restart, counters reset:* most clients generate a new `peer_id` per process, so the session key changes and a new row starts from zero; where the id is stable, `started` or a decreasing counter triggers the reset rule. Nothing is double counted; nothing is lost provided the previous session's last value was ingested.
- *A periodic announce is lost:* no effect. The next announce carries a larger cumulative value and the delta spans both intervals.
- *The final `stopped` is lost:* the transfer between the last ingested announce and the stop is never credited. This is the only real loss in the system and it is bounded by what one peer can transfer in one interval. That is why terminal events take the durable path (K5).

The tracker cannot verify what clients report; detecting clients that lie about counters is a separate anti-cheat problem and out of scope.

**Hot rows and deadlocks.** Naively, 11,000 single-row `UPDATE user_stats` statements per second from many consumers would contend on popular users and deadlock when batches touch the same users in different orders (topic 03 covers lock ordering in depth). The design avoids both: the topic is keyed by `user_id`, so one consumer owns a user at a time; each batch is aggregated in memory to one delta per user; and the single `UPDATE ... FROM unnest(...) ORDER BY user_id` applies them in a consistent order. A batch of 2,000 records becomes one transaction of a few statements: roughly six transactions per second per partition instead of thousands.

#### K4. The producer that stopped the tracker

**Where `send()` blocks.** `KafkaProducer.send()` is asynchronous only *after* two synchronous steps on the calling thread: it waits for topic metadata if it has none that is usable (first use, or a leader that just moved), and it waits for space in the record accumulator if `buffer.memory` is exhausted. Both waits are bounded by `max.block.ms`, which defaults to 60 seconds. During a rolling broker restart, leaders move, batches back up, the 32 MB default buffer fills in well under a second at this event rate, and from then on every `send()` parks its caller for up to a minute. The callers are event loops. Sixteen parked threads and the tracker is silent, with the socket buffers overflowing exactly as in J1.

**Why ignoring the future does not help.** The future represents the broker's acknowledgement. The blocking happens before a future exists. "Fire and forget" still waits at the door.

**Design** (section 4.4):
1. Event loops call only `queue.offer()` on a bounded in-memory queue. It returns immediately; when full, a counter is incremented and the record is dropped (or, for terminal events, counted and alerted on).
2. A dedicated publisher thread per stream drains the queue and calls `send()`. If Kafka blocks, only that thread waits, the queue fills, and drops begin. The announce path is unaffected.
3. `max.block.ms` on the publisher is still set low (100 ms lossy, 1 s durable) so one bad interval does not leave the publisher parked for a minute with a queue full of stale data.
4. Send callbacks run on the producer's I/O thread: they only increment counters. No logging per failure (log lines at 10,000/s are their own outage).
5. The producer is created and warmed (a metadata fetch) at startup, outside any event loop, and Kafka being unreachable does not fail the tracker's readiness.

The general rule: on an event loop, the only acceptable interface to another subsystem is a non-blocking hand-off with an explicit overflow policy.

#### K5. Lossy versus durable

| Stream | Guarantee | Producer settings | Why loss is acceptable (or not) |
|---|---|---|---|
| Swarm-health telemetry | At-most-once, 1% sampled | `acks=1`, no retries, small `max.block.ms`, drop on full queue | It is already a sample; rollups are statistical. Losing a minute thins the sample for that minute |
| Periodic private announces (cumulative) | At-most-once per message, **eventually complete per session** | Same lossy producer | Each message is superseded by the next from the same session (K3). Loss delays credit; it does not remove it |
| Terminal events (`stopped`, `completed`) | At-least-once, deduplicated downstream | `acks=all`, idempotent producer, long `delivery.timeout.ms`, separate larger queue, drops alerted | Nothing follows a `stopped` to heal it. Low volume: with sessions averaging a few hours, 20M / 14,400 s is about 1,400/s |

Splitting by *what follows the message* is the key idea: durability is spent only where no later message carries the same information.

**Worst-case loss for a user.** The credit for a session's tail is lost when the last periodic announce(s) *and* the `stopped` event for that session all fail to arrive, or when the client vanishes without sending `stopped` (crash, network loss), which no server design can fix. The amount is whatever the peer transferred since its last ingested announce: normally under one interval (30 minutes) of transfer; during a Kafka outage of length T, up to T plus one interval, and only for sessions that *ended* during the outage. Sessions that continue past the outage lose nothing.

**Measuring loss on a lossy path.**
- Count at the source: announces handled, records offered, records dropped at the queue, sends failed. All as counters, per stream.
- Count at the sink: records consumed.
- Reconcile: `offered - dropped - failed` should equal `consumed` within in-flight lag. Alert on the *ratio* of loss, not its presence: 0.1% on telemetry is fine, any sustained loss on the durable queue pages.
- For ratio specifically, a daily audit job compares sessions that ended without a terminal event against expectation.

A lossy path without loss accounting is indistinguishable from a broken one.

#### K6. Keys, partitions and volume

| Stream | Rate | Size | Volume |
|---|---|---|---|
| Telemetry sample (1% of all announces) | 830/s average | about 200 bytes | about 14 GB/day |
| Ratio, periodic | 11,000/s | about 120 bytes | 1.3 MB/s, about 115 GB/day before compression and replication |
| Ratio, terminal | about 1,400/s | about 120 bytes | about 15 GB/day |

Unsampled, the full announce stream would be 83,000/s x 200 bytes = about 1.4 TB/day, which is why sampling happens at the tracker and not downstream.

**Keys.**
- **Ratio: `user_id`.** One consumer owns a user (no cross-consumer row contention), and a session's records stay in order within a partition. Periodic and terminal records come from two producers, so their relative order is not guaranteed even on the same partition (topic 01, K3); the tracker timestamp guard in the consumer makes that harmless. Users are not heavily skewed: even a seedbox with a thousand torrents is under one record per second.
- **Telemetry: no key.** Keying by `info_hash` looks natural and is wrong on the day of the giant swarm: 2 million of 150 million peers is 1.3% of all records landing on one partition, more with several large swarms hashing together, while the consumer needs no per-torrent ordering at all because it aggregates commutative counts. With a null key the producer's sticky partitioner fills batches evenly across partitions. Choose a key only when the consumer needs ordering or co-location for it. (Hot-key mitigation when you *do* need the key is covered in topics 03 and 07.)

Partition counts: 12 for telemetry, 32 for ratio is ample; throughput per partition is tens of kilobytes per second.

#### K7. [Staff] Kafka is unavailable for an hour

**What each stream loses.**
- *Telemetry:* the queue fills in seconds; an hour of samples is dropped. Dashboards show a gap. No backfill; nobody should want one.
- *Periodic ratio:* an hour of records dropped (about 40 million). For every session still alive when Kafka returns, the first announce afterwards carries the full cumulative value and the consumer credits the entire hour in one delta. **Self-healing, no action.**
- *Terminal events:* the durable queue holds 1,000,000 records, about 12 minutes at 1,400/s; the producer's own buffer and `delivery.timeout.ms` cover little more. Events beyond that are dropped and counted. For those sessions the tail since their last ingested announce is lost: up to the outage length plus one interval of transfer each.

**Announces are unaffected throughout.** That is the property the design exists to protect, and the first thing to verify during the incident.

**What to tell users.** Precisely: peer discovery was never affected; credit for sessions that are still running is complete; sessions that *stopped* during the affected window may be missing up to about an hour and a half of upload/download credit. Because the drop counters identify the window and `peer_session` identifies sessions whose last record predates it with no terminal event, the affected users can be listed and compensated by policy (for example, crediting at the session's prior average rate) rather than by guesswork.

**What "nothing is lost" would require.** A local durable spool for terminal events on each tracker node: an append-only file written by the publisher thread (never an event loop), fsynced in groups, replayed into Kafka on recovery, with the downstream consumer's idempotency absorbing replays. At 1,400 small records per second that is cheap: an hour is about 600 MB. It is worth building for terminal events on a private tracker where ratio drives bans, and not worth building for anything else. Extending it to periodic announces would add disk I/O and an 80 GB/day spool to protect data that the next announce repairs for free. The remaining unfixable case is the client that disappears without a `stopped`; say so, rather than promising exactness the protocol cannot deliver.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Throughput collapses, CPU idle, `UdpRcvbufErrors` climbing | Blocking call (JDBC, DNS, logging, `send()`, `sync()`) on an event loop | Memory-only handlers; full in-memory lookup tables; bounded offload with shedding |
| Tracker freezes during broker restarts | `KafkaProducer.send()` waits up to `max.block.ms` (60 s default) for metadata or buffer space | `offer()` to a bounded queue; publisher thread; low `max.block.ms`; count drops |
| 48 GB heap, minute-long full collections | A billion small, medium-lived, pointer-linked objects; no compressed references above 32 GB | Pack peers into `long`s in segmented primitive arrays (Flyweight); 8 bytes, zero objects per peer |
| "Use ZGC" / "go off-heap" as first response | Treating the collector, not the data layout, as the problem | Fix layout first; `long[]` bodies are not traced; off-heap only past 32 GB or for mmap |
| Announce on a huge swarm takes milliseconds | Copy-and-shuffle selection; one giant table rehashed under a lock | O(`numwant`) random-start walk; segmented tables; bounded critical sections |
| Small swarms cannot find peers | Peers of one torrent spread over nodes | Route by `hash(info_hash)`; stateless HMAC connection ids so any node can accept the handshake |
| Tracker used as a DDoS reflector | Answering announces from unverified sources; honouring the `ip` parameter | Connect handshake, silent drop on bad id, ignore `ip`, cap `numwant` |
| Swarms flap after raising the interval | TTL shorter than the new interval | Raise TTL first, then the interval; jitter |
| Empty swarms for 30 minutes after restart | No snapshot or standby; clients given a normal interval while lists are empty | Fuzzy snapshot + warm standby; probation TTL; short interval during warm-up |
| Ratio double counted or lost | Delta-based accounting over at-least-once or lossy delivery | Pass cumulative counters through; consumer diffs against stored baseline with a timestamp guard; durable path only for terminal events |
| Hot partition in the stats topic | Keying telemetry by `info_hash` | No key where no ordering is needed |
| Over capacity with no new hardware | Treating load as external | `numwant` cap and seeder suppression (immediate), interval (one interval of lag) |
