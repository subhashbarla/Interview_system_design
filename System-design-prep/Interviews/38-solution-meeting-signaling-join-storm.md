# 38 — Solution: Meeting Signalling and the Top-of-Hour Join Storm (Zoom)

Staff-level reference guide for `38-problem-meeting-signaling-join-storm.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The herd is on the calendar, so most of its work is done before it arrives. Between T-7 and T-2 minutes a pre-warmer loads meeting metadata into the cache, decides each occurrence's home region, and creates its live state; clients fetch a signed join ticket early, with jitter. At :00 a join is a WebSocket handshake to a stateless gateway, an offline signature check, and **one atomic script** in a clustered in-memory store that enforces capacity, lock, host assignment and reconnect identity and stamps a per-meeting sequence number. Pools are fixed-size and warm before a pod reports ready. Admission is a continuous token bucket with priority classes, and in-meeting control traffic has its own bulkhead so running meetings never pay for new ones. Connections are the source of truth; the roster store is a rebuildable view guarded by gateway leases and placement epochs. Reminders are minute-bucketed rows claimed in parallel slots, released with deliberate jitter, deduplicated at the sender, and mostly replaced by on-device notifications.

All capacity figures below are planning assumptions with the arithmetic shown, not measurements or published Zoom numbers.

---

## 1. High-level design

```
                         T-7 .. T-2 min (quiet minutes)                    T-0 (the herd)
                 +------------------------------------+
                 | Pre-warmer (per region)            |
                 | scan occurrences starting soon     |
                 | -> cache metadata                  |
                 | -> decide placement (home region)  |
                 | -> create live meta (WAITING)      |
                 +---+-------------+-------------+----+
                     |             |             |
                     v             v             v
              +-----------+  +-----------+  +------------------+
              | Meeting   |  | Placement |  | Live state       |
  Clients     | directory |  | (owner-   |  | Redis Cluster    |
     |        | Postgres, |  | region    |  | m:{id}:meta      |
     |        | sharded   |  | Postgres, |  | m:{id}:roster    |
     |        | + Redis   |  | epoch)    |  | m:{id}:waiting   |
     |        | cache     |  +-----+-----+  +---^---------+----+
     |        +-----^-----+        ^            |         | sharded pub/sub
     |              |              |            |         v (ordered per meeting)
     | 1. POST /prejoin (early, jittered)       |   +-----------+
     +------> +-----------------------------+   |   | other     |
     |        | Join API (stateless)        |   |   | gateways  |
     |        | admission: token bucket +   |   |   +-----------+
     |        | priority + bulkheads        |   |
     |        | State pattern -> decision   |   | 3. attach.lua (atomic)
     | <----- | signed ticket (10 min)      |   |
     |        +-----------------------------+   |
     |                                          |
     | 2. WebSocket + ticket             +------+---------------+
     +---------------------------------->| Signalling gateway   |
                                         | (Netty, stateless,   |----> Kafka meeting.events
                                         | verifies ticket      |      meeting.lifecycle
                                         | offline, holds lease)|      (async, off the live path)
                                         +----------------------+

  Reminders:  Postgres reminder_due (minute, slot) --claim--> Dispatchers --jittered release-->
              Kafka reminders.due --> Push / email senders (dedup key) --> APNs / FCM / SMTP
```

### Join flow

1. **Pre-join** (when the client sees the meeting coming up, or when the link landing page loads; delayed by a random 0–60 s if the start is minutes away): `POST /prejoin`. Join API authenticates, reads cached metadata, checks passcode and entitlement, resolves placement, runs the State-pattern decision for the user experience, and returns a signed ticket plus the gateway address in the home region.
2. **Attach** (the click): the client opens a WebSocket to a gateway and sends the ticket. The gateway verifies the signature and expiry locally — no database, no service call.
3. The gateway runs `attach.lua` on the meeting's shard. The script enforces invariants, updates the roster, increments the meeting's sequence, and publishes the roster event on the meeting's channel. The gateway returns `ATTACHED` with the sequence and a roster snapshot.
4. Asynchronously the gateway produces the join to Kafka for attendance, billing and recording triggers.

### In-meeting flow

Control operations (mute, admit, lock, end) arrive on the WebSocket, run as small scripts on the same shard (each bumps `seq` and publishes), and fan out through the gateways subscribed to that meeting's channel. Ephemeral signals (reactions, talking indicators) skip the store and go gateway to gateway without a sequence.

### Capacity sketch

- **Gateways:** 30M connections at 100,000 per node = 300 nodes, 450 with headroom. New connections at the peak: 200,000/s over 300 nodes = about 670 TLS handshakes/s per node.
- **Join API:** with pre-join, the peak-second work moves to the gateways. Pre-join load is spread: 21M tickets over about 5 minutes = 70,000/s; at roughly 2 ms CPU each that is 140 cores, or 100 eight-core pods at under 20% — static capacity (A1).
- **Live store:** attaches 200,000/s, leaves about the same at :00 (earlier meetings end as new ones start), control events up to 1M/s. At an assumed 60,000 small scripts/s per primary: 1.4M / 60k = 24 primaries worldwide at the limit, about 48 with headroom, plus replicas. Memory is trivial: 30M entries x about 300 bytes = 9 GB.

---

## 2. Low-level design

### API contracts

```
POST /v1/meetings/{meetingId}/prejoin
Body:  { "passcode": "…", "deviceId": "d-77", "displayName": "Asha" }
200:   { "ticket": "<signed>", "gatewayUrl": "wss://sig-fra.example/v1/signal",
         "expect": "ADMIT" | "WAITING_ROOM" | "WAIT_FOR_HOST",
         "placementEpoch": 3, "expiresAt": "2026-11-30T10:07:00Z" }
403:   { "code": "BAD_PASSCODE" | "NOT_INVITED" }
410:   { "code": "MEETING_ENDED" }
429:   { "code": "BUSY", "retryAfterMs": 1840 }          # jittered by the server; client shows "Connecting…"

WebSocket wss://…/v1/signal        (ticket sent in the first frame, not the URL)
-> { "t": "ATTACH", "ticket": "<signed>", "connGen": 1732960800123 }
<- { "t": "ATTACHED", "seq": 412, "role": "GUEST", "roster": [ … ] }
<- { "t": "WAITING" } | { "t": "REJECTED", "code": "FULL" | "LOCKED" | "ENDED" }
<- { "t": "REDIRECT", "gatewayUrl": "…", "placementEpoch": 4 }       # stale placement
<- { "t": "EV", "seq": 413, "type": "JOINED" | "LEFT" | "MUTED" | …, "pid": "…" }
-> { "t": "RESYNC", "haveSeq": 409 }      <- { "t": "SNAPSHOT", "seq": 415, "roster": [ … ] }

gRPC (region to region)
PlacementService.Resolve(occurrenceId) -> { homeRegion, epoch }
```

Ticket claims: meeting id, occurrence id, participant id (stable per user-and-device per occurrence), user id, role, placement epoch, home region, expiry (10 minutes). Signed with an asymmetric key; gateways hold the public keys. A ticket is permission to **attempt** an attach, not a reserved seat.

### Schemas

Meeting directory (PostgreSQL, sharded by `meeting_id`; the id embeds owner region and logical shard):

```sql
CREATE TABLE meeting (
    meeting_id     BIGINT PRIMARY KEY,
    account_id     BIGINT      NOT NULL,
    host_user_id   BIGINT      NOT NULL,
    passcode_hash  VARCHAR(100),
    capacity       INT         NOT NULL,
    waiting_room   BOOLEAN     NOT NULL DEFAULT false,
    join_before_host BOOLEAN   NOT NULL DEFAULT false,
    version        INT         NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE meeting_occurrence (
    occurrence_id  BIGINT PRIMARY KEY,
    meeting_id     BIGINT      NOT NULL,
    start_at       TIMESTAMPTZ NOT NULL,
    duration_min   INT         NOT NULL,
    status         VARCHAR(12) NOT NULL DEFAULT 'SCHEDULED'      -- SCHEDULED | CANCELLED | DONE
);
-- Serves the pre-warmer: small (only future, live occurrences), ordered by time, covering.
CREATE INDEX ix_occ_upcoming ON meeting_occurrence (start_at) INCLUDE (meeting_id)
    WHERE status = 'SCHEDULED';
CREATE INDEX ix_occ_meeting ON meeting_occurrence (meeting_id, start_at);
```

Placement (in the occurrence's owner region):

```sql
CREATE TABLE occurrence_placement (
    occurrence_id  BIGINT PRIMARY KEY,
    home_region    VARCHAR(16) NOT NULL,
    epoch          INT         NOT NULL DEFAULT 1,       -- fencing token
    decided_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

Live state (Redis Cluster; the `{…}` hash tag puts one meeting's keys in one slot):

```
m:{<occId>}:meta      hash   state, capacity, locked, waitingRoom, joinBeforeHost, epoch, seq, hostPid, startedAt
m:{<occId>}:roster    hash   pid -> {"uid":…, "gw":"gw-fra-112", "gwEpoch":88, "connGen":…, "role":"GUEST", "muted":false}
m:{<occId>}:waiting   hash   pid -> same shape
{m:<occId>}:ev        sharded pub/sub channel for roster/control events
gw:<gwId>             string = gateway epoch, TTL 15 s (lease, refreshed every 5 s)
gwm:<gwId>:<epoch>    set of occurrence ids this gateway has participants in
```

Reminders (PostgreSQL, separate cluster):

```sql
CREATE TABLE reminder_due (
    fire_minute     TIMESTAMPTZ NOT NULL,              -- target time truncated to the minute
    slot            SMALLINT    NOT NULL,              -- hash(occurrence_id) % 256
    occurrence_id   BIGINT      NOT NULL,
    offset_min      SMALLINT    NOT NULL,
    meeting_version INT         NOT NULL,              -- version when scheduled; checked at fire time
    PRIMARY KEY (fire_minute, slot, occurrence_id, offset_min)
) PARTITION BY RANGE (fire_minute);                    -- daily partitions, dropped after 2 days

CREATE TABLE reminder_bucket (
    fire_minute  TIMESTAMPTZ NOT NULL,
    slot         SMALLINT    NOT NULL,
    state        VARCHAR(8)  NOT NULL DEFAULT 'PENDING',   -- PENDING | CLAIMED | DONE
    claimed_by   VARCHAR(64),
    lease_until  TIMESTAMPTZ,
    attempt      INT         NOT NULL DEFAULT 0,
    PRIMARY KEY (fire_minute, slot)
);
CREATE INDEX ix_bucket_open ON reminder_bucket (fire_minute) WHERE state <> 'DONE';
```

One row per occurrence-and-offset (not per invitee): 25M to 50M rows a day instead of 100M+, and a reschedule touches one row. Invitees are expanded at fire time.

### Key classes: State, Token Bucket, Bulkhead

```java
public enum Phase { SCHEDULED, WAITING_FOR_HOST, IN_PROGRESS, ENDED }

public sealed interface JoinDecision permits Admit, HoldForHost, HoldInWaitingRoom, Reject {}
public record Admit(Role role) implements JoinDecision {}
public record HoldForHost() implements JoinDecision {}
public record HoldInWaitingRoom() implements JoinDecision {}
public record Reject(String code) implements JoinDecision {}

/** State pattern: what a join means depends on where the meeting is in its lifecycle. */
public interface MeetingPhase {
    Phase phase();
    JoinDecision onJoin(MeetingView meeting, Joiner joiner);
}

@Component
final class WaitingForHostPhase implements MeetingPhase {
    @Override public Phase phase() { return Phase.WAITING_FOR_HOST; }

    @Override
    public JoinDecision onJoin(MeetingView m, Joiner j) {
        if (j.isHostOf(m)) return new Admit(Role.HOST);                 // arriving host starts the meeting
        if (m.waitingRoom()) return new HoldInWaitingRoom();
        return m.joinBeforeHost() ? new Admit(Role.GUEST) : new HoldForHost();
    }
}

@Component
final class InProgressPhase implements MeetingPhase {
    @Override public Phase phase() { return Phase.IN_PROGRESS; }

    @Override
    public JoinDecision onJoin(MeetingView m, Joiner j) {
        if (j.isHostOf(m)) return new Admit(Role.HOST);
        if (m.locked()) return new Reject("LOCKED");
        if (m.waitingRoom()) return new HoldInWaitingRoom();
        return new Admit(Role.GUEST);                                   // capacity is NOT decided here (J4)
    }
}

@Component
final class EndedPhase implements MeetingPhase {
    @Override public Phase phase() { return Phase.ENDED; }
    @Override public JoinDecision onJoin(MeetingView m, Joiner j) { return new Reject("ENDED"); }
}
```

```java
/** Continuous-refill token bucket (GCRA form). Lock-free: one CAS per acquire. */
public final class TokenBucket {
    private final long nanosPerToken;
    private final long burstNanos;                 // capacity * nanosPerToken
    private final LongSupplier clock;
    private final AtomicLong theoreticalArrival;   // time at which the bucket would be full again

    public TokenBucket(double ratePerSecond, long capacity, LongSupplier nanoClock) {
        this.nanosPerToken = (long) (1_000_000_000L / ratePerSecond);
        this.burstNanos = capacity * nanosPerToken;
        this.clock = nanoClock;
        this.theoreticalArrival = new AtomicLong(nanoClock.getAsLong());
    }

    public boolean tryAcquire() {
        long now = clock.getAsLong();
        while (true) {
            long tat = theoreticalArrival.get();
            long next = Math.max(tat, now) + nanosPerToken;
            if (next - now > burstNanos) return false;                  // empty: caller is told to back off
            if (theoreticalArrival.compareAndSet(tat, next)) return true;
        }
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Live meeting state | Redis Cluster, one hash-tagged key group per meeting, Lua scripts | Sub-millisecond atomic check-and-update per meeting; per-meeting serial order for free; ordered publish from inside the script | **PostgreSQL rows**: correct, but 1.4M short transactions/s of data that is worthless after the meeting is the wrong cost; hot webinar rows queue (03). **Actor per meeting pinned to one node**: atomicity for free and no shared store, a legitimate design; rejected because a 100,000-participant webinar exceeds one node's connections and every deploy migrates state. **Compare-and-set from the JVM**: retries thrash on hot meetings (J4) |
| Join credential | Signed, short-lived ticket verified offline by gateways | Removes auth, directory and placement calls from the peak second | **Opaque session token looked up at attach**: a store read per attach at 200,000/s and a new hard dependency at exactly the wrong moment |
| Meeting directory | Sharded PostgreSQL + Redis cache, pre-warmed from the calendar | Durable, queryable metadata; zero directory reads at :00 for scheduled meetings | **Cache-aside only**: every one of 1.8M occurrences misses in the same minute (06, 16 cover stampedes; here we avoid the miss) |
| Placement | Single authoritative row per occurrence in its owner region, with an epoch | Exactly one home region; fencing on moves | **Multi-region last-writer-wins table**: both regions "win" locally, then one is silently overwritten after both served users. **Global consensus store on the join path**: correct but puts a cross-region quorum round trip on every unstarted meeting; pre-deciding at T-5 makes it unnecessary |
| Live event transport | Sharded pub/sub from inside the script; clients order by `seq` and resync on gaps | Lowest latency, ordered per meeting, no extra system on the live path | **Kafka for live fan-out**: tens of milliseconds more, 30M-connection fan-out is not a consumer-group shape, and a Kafka incident would freeze meetings |
| Durable event record | Kafka (`meeting.events`, `meeting.lifecycle`), produced asynchronously by gateways | Attendance, billing, recording triggers, replay | Writing these synchronously to a database on the attach path |
| Admission | In-process token bucket per pod + per-class semaphores; limits derived from measured downstream capacity | Protects the store and the gateways; keeps priority traffic flowing | **Central Redis rate limiter**: a network call and a new dependency per join. **Fixed-window counter**: admits a full window's burst in the first milliseconds |
| Reminders | Minute-and-slot bucketed table, claimed with `SKIP LOCKED`; Kafka between dispatchers and senders | Parallel, restartable, no in-memory timers | **JVM timers**: lost on restart, gigabytes of heap (J6). **One row per invitee**: 4x the rows and 4x the churn on reschedule. **Delay queue product**: viable; the bucket table is simple and uses what we run |
| Runtime | Java 21, Spring Boot 3; Netty gateways; fixed-size HikariCP pools | Predictable latency under a step load | Elastic pools with low idle minimums (J1) |

---

## 4. Production code and configuration

### 4.1 The atomic attach script

```lua
-- KEYS[1]=m:{id}:meta  KEYS[2]=m:{id}:roster  KEYS[3]=m:{id}:waiting
-- ARGV[1]=pid  ARGV[2]=entryJson  ARGV[3]=connGen  ARGV[4]=role ('host'|'guest')
-- ARGV[5]=nowMs  ARGV[6]=placementEpoch  ARGV[7]=channel  ARGV[8]=reassert ('1' when a gateway re-declares a live connection)
local m = redis.call('HMGET', KEYS[1], 'state', 'capacity', 'locked', 'epoch', 'waitingRoom', 'joinBeforeHost')
if not m[1] then return {'NO_MEETING'} end
if m[4] ~= ARGV[6] then return {'STALE_PLACEMENT'} end           -- fencing: ticket from an older placement
if m[1] == 'ENDED' then return {'ENDED'} end

local function commit(kind)
  local seq = redis.call('HINCRBY', KEYS[1], 'seq', 1)
  redis.call('PUBLISH', ARGV[7], cjson.encode({seq = seq, type = kind, pid = ARGV[1], entry = ARGV[2]}))
  return seq
end

-- Reconnect identity: the same participant with a newer connection replaces the old entry.
local existing = redis.call('HGET', KEYS[2], ARGV[1])
if existing then
  local gen = tonumber(cjson.decode(existing).connGen)
  local mine = tonumber(ARGV[3])
  if gen > mine then return {'STALE_CONN'} end
  if gen == mine then return {'ALREADY', redis.call('HGET', KEYS[1], 'seq')} end
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
  return {'REATTACHED', commit('REATTACHED')}
end

local isHost = (ARGV[4] == 'host')
if not isHost and ARGV[8] ~= '1' then
  if m[3] == '1' then return {'LOCKED'} end
  if m[5] == '1' or (m[1] == 'WAITING_FOR_HOST' and m[6] ~= '1') then
    redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
    return {'WAITING', commit('WAITING')}
  end
  if redis.call('HLEN', KEYS[2]) >= tonumber(m[2]) then return {'FULL'} end
end

redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
if isHost and redis.call('HEXISTS', KEYS[1], 'hostPid') == 0 then
  redis.call('HSET', KEYS[1], 'state', 'IN_PROGRESS', 'hostPid', ARGV[1], 'startedAt', ARGV[5])
elseif m[1] == 'WAITING_FOR_HOST' then                            -- join-before-host: first guest starts it
  redis.call('HSET', KEYS[1], 'state', 'IN_PROGRESS', 'startedAt', ARGV[5])
end
return {'JOINED', commit('JOINED')}
```

Notes:
- On Redis 7+ in cluster mode, prefer sharded publish (`SPUBLISH`) so the message stays on the meeting's shard instead of being broadcast to every node; check your version's rules for sharded publish inside scripts. The channel name carries the same hash tag.
- The matching detach script removes an entry **only if its `connGen` equals the caller's**, so a late leave from an old connection cannot evict the new one.

```java
@Component
class RosterStore {
    private static final RedisScript<List> ATTACH =
            RedisScript.of(new ClassPathResource("lua/attach.lua"), List.class);
    private final StringRedisTemplate redis;

    RosterStore(StringRedisTemplate redis) { this.redis = redis; }

    AttachResult attach(Ticket t, String entryJson, long connGen, boolean reassert) {
        String tag = "m:{" + t.occurrenceId() + "}";
        List<?> r = redis.execute(ATTACH,
                List.of(tag + ":meta", tag + ":roster", tag + ":waiting"),
                t.participantId(), entryJson, Long.toString(connGen),
                t.role() == Role.HOST ? "host" : "guest",
                Long.toString(System.currentTimeMillis()), Integer.toString(t.placementEpoch()),
                "{m:" + t.occurrenceId() + "}:ev", reassert ? "1" : "0");
        return AttachResult.parse(r);
    }
}
```

### 4.2 Admission: priority classes, token buckets, bulkheads

```java
public enum WorkClass { CONTROL, REATTACH, HOST_JOIN, GUEST_JOIN, PREJOIN }

@Component
public class AdmissionController {
    private final Map<WorkClass, Semaphore> bulkheads = new EnumMap<>(WorkClass.class);
    private final TokenBucket joinTotal;      // everything that creates load on the live store
    private final TokenBucket guestShare;     // guests may use at most ~85% of the total
    private final TokenBucket prejoin;        // lowest priority, generous delay tolerated

    public AdmissionController(AdmissionProperties p) {
        p.concurrency().forEach((wc, n) -> bulkheads.put(wc, new Semaphore(n)));
        this.joinTotal  = new TokenBucket(p.joinRate(), p.joinBurst(), System::nanoTime);
        this.guestShare = new TokenBucket(p.joinRate() * 0.85, p.joinBurst(), System::nanoTime);
        this.prejoin    = new TokenBucket(p.prejoinRate(), p.prejoinBurst(), System::nanoTime);
    }

    public <T> T run(WorkClass wc, Supplier<T> work) {
        boolean admitted = switch (wc) {
            case CONTROL            -> true;                                    // never rate-limited
            case REATTACH, HOST_JOIN -> joinTotal.tryAcquire();
            case GUEST_JOIN         -> guestShare.tryAcquire() && joinTotal.tryAcquire();
            case PREJOIN            -> prejoin.tryAcquire();
        };
        if (!admitted) throw new BusyException(retryAfterMs(wc));
        Semaphore bulkhead = bulkheads.get(wc);
        if (!bulkhead.tryAcquire()) throw new BusyException(retryAfterMs(wc)); // fail fast, never queue
        try {
            return work.get();
        } finally {
            bulkhead.release();
        }
    }

    private long retryAfterMs(WorkClass wc) {                                    // jitter prevents a synchronised retry wave
        long base = (wc == WorkClass.PREJOIN) ? 4_000 : 800;
        return base + ThreadLocalRandom.current().nextLong(base);
    }
}
```

`BusyException` maps to HTTP 429 with `retryAfterMs`, or a `BUSY` frame on the WebSocket. The client shows "Connecting…", not an error.

### 4.3 Warm before ready

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 16
      minimum-idle: 16               # fixed-size pool: nothing to grow at :00
      connection-timeout: 1000
      keepalive-time: 60000          # keeps idle connections alive through quiet minutes
      max-lifetime: 1800000          # Hikari adds a small random variance, so connections do not all retire together
management:
  endpoint:
    health:
      probes:
        enabled: true
      group:
        readiness:
          include: readinessState,warmup
```

```java
@Component("warmup")
class WarmupHealthIndicator implements HealthIndicator {
    private final HikariDataSource ds;
    private final DownstreamWarmer warmer;   // opens N keep-alive connections to each downstream, runs the Lua scripts once

    WarmupHealthIndicator(HikariDataSource ds, DownstreamWarmer warmer) { this.ds = ds; this.warmer = warmer; }

    @Override
    public Health health() {
        HikariPoolMXBean pool = ds.getHikariPoolMXBean();
        boolean dbWarm = pool != null && pool.getTotalConnections() >= ds.getMaximumPoolSize();
        return dbWarm && warmer.done() ? Health.up().build()
                                       : Health.outOfService().withDetail("dbWarm", dbWarm).build();
    }
}
```

The pool fills in the background after start-up even when `minimum-idle` equals the maximum, so readiness has to wait for it explicitly. JIT warm-up is topic 07.

### 4.4 Reminder claim and release

```sql
-- Dispatcher loop, every second: claim up to 4 slots that fire within the next 2 minutes.
UPDATE reminder_bucket b
   SET state = 'CLAIMED', claimed_by = :me,
       lease_until = now() + interval '3 minutes', attempt = attempt + 1
 WHERE (b.fire_minute, b.slot) IN (
        SELECT fire_minute, slot
          FROM reminder_bucket
         WHERE state <> 'DONE'
           AND fire_minute <= now() + interval '2 minutes'
           AND (state = 'PENDING' OR lease_until < now())
         ORDER BY fire_minute, slot
         LIMIT 4
           FOR UPDATE SKIP LOCKED)
RETURNING b.fire_minute, b.slot, b.attempt;
```

For each claimed slot the dispatcher reads its `reminder_due` rows, expands invitees, re-checks each occurrence's status and version about 20 seconds before the target, and produces to `reminders.due` at `target + hash(userId) % 45 s`. When the slot is fully produced it sets `state = 'DONE'` guarded by `claimed_by = :me AND attempt = :attempt`.

Senders deduplicate before calling the push provider: `SET rem:{occ}:{user}:{offset}:{channel} 1 NX EX 172800`; if the key already existed, skip.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. A herd you can see coming

An unplanned flash crowd gives you no notice and unknown size; all you can do is absorb, shed and scale reactively (07). Here you know, hours ahead and with good accuracy:

- **Which** meetings start at 10:00 (the occurrence table), and therefore which metadata will be read.
- **Roughly how many** people will join each (invitee count times a historical attendance rate) and from which regions.
- **When** they will click: a distribution around the start time that is stable day to day.

Work that moves out of the peak minute:

| Work | When instead |
|---|---|
| Load meeting metadata into cache | T-7 to T-2, at about 1.8M / 300 s = 6,000 occurrences/s |
| Decide home region | Same pass |
| Create live meta in the store | Same pass |
| Authenticate, check passcode and entitlement, issue ticket | Client pre-join, jittered over minutes |
| Open pools, load scripts, warm code paths | Before the pod is ready, long before :00 |
| Deliver reminders | Jittered, and mostly on-device (K5) |

What remains at :00 is TLS, a signature check and one script.

**Autoscaling:** not reactively. The ramp from 6,400/s to 200,000/s takes seconds; pods take minutes (07). And the herd repeats every 30 minutes all day, so capacity released at :10 is needed again at :25. For the **join API** the peak is about 100 pods at low utilisation — run it statically at business-hours peak with headroom and scale by **time of day and day of week**, not by load. For **gateways**, capacity follows concurrent connections (30M), which changes slowly across the day; scheduled scaling on the forecast works, and scale-in has to be a slow drain (J7). Reactive autoscaling stays as a safety net only.

#### A2. Dependency budget of a join

A naive join touches, in order: DNS and load balancer, identity (token validation), meeting directory (database), account entitlements (capacity, features), passcode check, placement (which region), media-server allocation (another team), live-state write, gateway selection, WebSocket handshake, roster read, and an event publish. Eleven dependencies, each with its own tail latency and its own failure at 200,000/s.

Redesigned:

- **Before the click (pre-join):** identity, directory (from cache), entitlements, passcode when it is embedded in the link, placement. Output: a signed ticket and a gateway address.
- **At the click:** TLS + WebSocket handshake to a gateway; offline ticket verification; one script.
- **After the attach, asynchronously:** Kafka publish; attendance; media allocation proceeds in parallel on its own path.

What cannot be precomputed:
- The **atomic roster decision** — capacity, lock, waiting room and who is host depend on who else arrived first.
- **Interactive input**: a passcode typed after the click, a name change.
- **Cold joiners**: someone who clicks a link with no prior page load has no ticket. They take the full path through the join API at guest priority. Budget for them (a meaningful minority), and make the landing page itself trigger pre-join so the page load buys the head start.
- **Late edits**: a meeting changed after tickets were issued (K3).

#### A3. Admission control

Limit in three places, each cheaper than the next:

1. **Client:** jitter everything automatic — pre-join, calendar-triggered auto-join, reconnect (32). Human clicks are already spread over tens of seconds; programs fire on the second.
2. **Edge:** coarse per-IP and per-account limits against abuse and broken clients.
3. **Service and gateway:** the token bucket of 4.2, sized to what the live store and gateways can take, with priority.

Priority, highest first:

| Class | Why |
|---|---|
| In-meeting control (mute, admit, end) | Running meetings are the product. Own bulkhead, never rate-limited |
| Reattach of existing participants | They were already admitted; dropping them makes a running meeting worse |
| Hosts | A meeting without its host blocks everyone else in it; one host admitted unblocks many guests |
| Guests | The bulk; delayed first |
| Pre-join | An optimisation; safe to delay by seconds |

**What a limited user sees:** "Connecting…" for one to three seconds while the client retries after the server-supplied jittered delay. At a 25% deficit (200k offered, 150k capacity) the backlog clears as soon as offered load drops below capacity, which the join curve does within seconds of the peak. Nobody notices a two-second delay at the start of a meeting; everybody notices an error dialog.

**Why a plain 503 is the worst answer:** clients and users retry immediately and in unison, so the rejected 50,000/s return on top of the next second's 200,000/s. The limiter then rejects more, and the retry wave grows — a storm you manufactured (24 covers retry budgets). The response must carry a delay, the delay must be jittered, and the client must honour it.

One more property worth stating: reject **early and cheaply**. A rejected join should cost a bucket check, not a TLS handshake plus a script. So gateways apply the bucket before reading the ticket, and stop accepting new sockets (leave them in the listen backlog) before they are saturated.

#### A4. One meeting, one region

If each region decides locally ("no live state here, so I start it"), Frankfurt and Singapore both create the meeting. Two rosters, two hosts-in-waiting, two media sessions; each participant sees half the room.

A multi-region last-writer-wins table does not help: both conditional writes succeed against their local replica, both regions proceed, and replication later picks one "winner" after both have admitted users.

Design: **exactly one authority per occurrence, chosen statically.** The meeting id embeds its **owner region** (the host account's home). Only the owner region's placement table may create the record:

```sql
INSERT INTO occurrence_placement (occurrence_id, home_region)
VALUES (:occ, :proposedRegion)
ON CONFLICT (occurrence_id) DO NOTHING;
SELECT home_region, epoch FROM occurrence_placement WHERE occurrence_id = :occ;
```

The primary key decides the winner; every caller reads the same row. Other regions call `Resolve` on the owner and cache the answer with its epoch. The ticket carries region and epoch; the gateway and the script reject a mismatch.

Then remove the race from the peak altogether: for scheduled meetings the **pre-warmer in the owner region decides placement at T-5 minutes**, choosing the region from the host's location and the invitees' geography. By the time anyone clicks, every region already has the answer cached. Only instant meetings decide at creation time, and those are created by one person in one region — no race.

The home region need not be the owner region: a meeting owned by a US account whose attendees are all in Europe can be homed in Frankfurt. Authority over the record and location of the meeting are separate.

#### A5. Single points of failure

| Component | Blast radius | Mitigation |
|---|---|---|
| Join API pods | None individually | Stateless, zonal spread; tickets already issued keep working without the join API at all |
| Meeting directory shard | New pre-joins for uncached meetings on that shard fail; pre-warmed and running meetings unaffected | Replica failover; cache TTL longer than a failover |
| Ticket signing key service | No new tickets | Keys cached in the join API; overlapping key rotation; gateways hold public keys locally |
| Placement store (owner region) | Unstarted, un-pre-decided meetings owned by that region cannot be placed | Pre-decision at T-5 shrinks the exposed set to instant meetings; secondary authority with epoch bump (K4) |
| A gateway node | Its 100,000 participants reconnect elsewhere within seconds | Client reconnect with jitter (32); lease-based ghost removal (K2) |
| **A live-store shard** | Meetings on that shard cannot attach or change roster until the replica is promoted (seconds); media continues | Replica per primary across zones; scripts retried by gateways |
| Live-store shard **after failover** | Asynchronous replication: the last fraction of a second of roster writes is gone. Some participants connected and in the call are missing from the roster; some who left are still listed; `seq` may have gone backwards | Gateways are the source of truth: on detecting the failover they re-assert every live connection for that shard (K2). The promoted primary adds a large constant to `seq` (or meta carries a store epoch) so clients see a discontinuity and resync |
| Pub/sub delivery | At-most-once: an event can be missed by a gateway | `seq` gaps trigger resync (K6) |
| Kafka | No attendance, billing or recording triggers; meetings continue | Off the live path; local journal and level-triggered fallback (K7) |
| Pre-warmer | Meetings fall back to lazy creation: slower joins, cache misses at :00 | Run in every region, idempotent, alert on "occurrences starting in 2 minutes without live meta" |

The pre-warmer row is the Staff-level one: an optimisation that everything depends on becomes a hidden hard dependency unless the lazy path is exercised daily (route a few percent of meetings through it deliberately).

#### A6. Consistency versus availability

| Data | Cost of being briefly wrong | Choice |
|---|---|---|
| Capacity limit | Licence breach, media overload on big webinars | Strict: enforced in the script. If the shard is unreachable, the attach fails and retries |
| Host role | Two people with host controls, or none | Strict: single field set under the script |
| Waiting-room admission, lock flag | A stranger enters a locked or gated meeting — a security incident | Strict, same mechanism |
| Placement | Split meeting | Strict: single authority. Under an inter-region partition, a non-owner region cannot place an undecided meeting; it serves only meetings whose placement it has cached. Refusing to start beats starting twice |
| Roster as displayed | A name appears a second late | Eventual, ordered by `seq`, self-healing by snapshot |
| Attendance reports | A report is minutes late | Eventual; reconciled at meeting end |
| Reminders | Late by seconds; rarely duplicated | Available: at-least-once with dedup |

During a partition between regions, running meetings are unaffected — all their state is in the home region. The only strict cross-region dependency is placement of undecided meetings, which pre-decision makes rare.

#### A7. [Staff] Region loss at 09:58

**Capacity.** Three regions sized so each runs at 60% at peak. Lose one: the other two carry 1/2 each instead of 1/3, so 90% utilisation. That works only because the 60% rule was held; state it as the policy ("N+1 by region, measured at the top-of-hour peak, not the daily average").

**Running meetings in the dead region.** Their signalling and media are gone. Clients detect the dropped connection and reconnect; DNS or anycast now sends them to a surviving region. That region has no live state and a cached placement pointing at the dead region, so it asks for a re-placement (below). The first reattaching participant recreates the meeting's live meta from the directory (a cross-region replica, possibly seconds stale — acceptable) with the new epoch; the others attach to it. The roster rebuilds from the people who are actually there. Host identity survives because the role is in the ticket and the directory, not only in the lost store.

**Pre-decided placements.** A third of the 10:00 meetings were homed to the dead region at 09:55. Region health is a global, versioned flag flipped by automation with human confirmation. When a region is marked down:
- Placement authority for occurrences **homed there** moves: the owner region (if alive) rewrites `home_region` and increments `epoch`. For occurrences **owned by** the dead region, a designated secondary authority takes over, also with an epoch bump, using its asynchronously replicated copy of the table.
- Tickets issued with the old epoch are rejected at the gateway with `REDIRECT`; the client fetches a new one. That is an extra pre-join for a third of users, at priority just below reattach.
- The surviving regions' pre-warmers re-run for the affected occurrences.

**The collision.** The reconnect storm (a third of 30M connections) lands on top of the 10:00 herd. Admission priority handles the order: control, then reattach, then hosts, then guests. Guests of new meetings wait a few seconds longer; meetings in progress recover first.

**What to turn off:** pre-join for meetings more than 10 minutes out; attendance and analytics consumers (let lag build); non-essential roster features (reactions fan-out limits); automatic cloud-recording start may be delayed by seconds but not dropped. Media-quality reductions are the media plane's lever.

**Fail back:** not at :00 or :30. When the region is healthy, mark it available for **new** placements only, at a quiet minute such as :40. Never migrate running meetings back. The old region's stale live state is harmless because its epoch is lower; flush it before re-admitting the region.

**What to have rehearsed:** the health flag flip, the epoch bump, and a monthly exercise that drains one region at 09:55 on a normal weekday.

### Java, Spring Boot, and concurrency

#### J1. Cold pools at :00

**Why the pool is small.** With `minimumIdle` below `maximumPoolSize`, HikariCP retires connections idle longer than `idleTimeout` (10 minutes by default) down to the minimum. After 20 quiet minutes the pool holds 5.

**The arithmetic.** Steady state needs 2,000 req/s x 0.025 s = **50 connections**. At :00:00 there are 5, which serve 5 / 0.025 = 200 req/s. HikariCP creates new connections on a background thread, effectively one at a time; at 40 ms each that is 25 new connections per second, each adding 40 req/s of capacity. Capacity after `t` seconds is about `200 + 1000t` req/s, reaching 2,000 at t = 1.8 s. Until then the backlog grows: the integral of `(1800 - 1000t)` from 0 to 1.8 is about **1,600 requests** queued for a connection. Anything waiting longer than `connectionTimeout` (1 s) fails. Tomcat's 200 threads are all parked in `getConnection()` within the first 100 ms, so unrelated endpoints stall too. A few seconds later the pool is large enough, the queue drains, and the graphs look fine — which is why this bug survives for months as "a blip at the top of the hour".

**HTTP client and Redis.** Same mechanism. Outbound HTTP pools evict idle connections after a timeout, and the server side closes keep-alive connections it has not used for tens of seconds; after quiet minutes every call at :00 needs TCP and TLS handshakes at once. A pooled Redis client with a low minimum idle behaves like Hikari; a single multiplexed connection (Lettuce's default mode) stays up, which is one reason to prefer it.

**What the database sees.** 100 pods x 45 extra connections within two seconds = 4,500 connection establishments: process creation, TLS handshakes and authentication, exactly when it is about to receive peak query load. With a connection pooler in front, the pooler absorbs it; without one, the database's own CPU spike adds latency to the queries that did get a connection.

**Fix:**
1. **Fixed-size pool**: `minimum-idle = maximum-pool-size`, sized from the arithmetic (50 needed at peak across the path; with pre-join spreading the load, 16 per pod is ample), plus `keepalive-time` so idle connections stay valid.
2. **Readiness waits for a full pool** and for warmed downstream connections (4.3).
3. HTTP clients: keep-alive longer than the quiet gap, a minimum of warm connections maintained by a light synthetic call from :55, and connection TTLs with jitter.
4. A pooler in front of PostgreSQL so application restarts and scale-outs do not translate into backend churn.
5. Better still, the redesign: at :00 the join path does not touch the database at all.

Metric that reveals it: `hikaricp_connections` (total) plotted against time shows a sawtooth aligned to the clock; `hikaricp_connections_pending` spikes at :00 and :30.

#### J2. Token bucket

**Defects in the teammate's version:**
1. **Burst shape.** It is a fixed window, not a token bucket. All 5,000 tokens are available at the start of each second; at :00:00 they are consumed in the first 25 ms and the next 975 ms reject everything. Downstream sees 5,000 requests in 25 ms — a 200,000/s instantaneous rate — then silence. A herd in, a herd out.
2. **Window boundary.** 5,000 at the end of one window plus 5,000 at the start of the next: 10,000 in a few milliseconds.
3. **Contention.** One monitor on the hottest path; under thousands of concurrent callers it serialises them, and on JDK 21 virtual threads contended `synchronized` adds pinning (06).
4. **Refill depends on the scheduler.** `@Scheduled` shares a small scheduling pool by default; if another job is slow, refill is late and the service rejects everything for no reason.
5. **The limit scales with pod count.** 40 pods allow 200,000/s; scale to 100 and the fleet allows 500,000/s into the same live store. The limiter's total changes whenever the deployment does.
6. No priority, no `Retry-After`.

**Lock-free bucket:** section 2. It stores one number — the theoretical arrival time at which the bucket would be full again — and advances it by one interval per token with a compare-and-set. Refill is implicit in the clock, so there is no refill thread, tokens arrive continuously (one every 200 µs at 5,000/s), and the burst is bounded by `capacity`. Set the burst small, on the order of 50–100 ms of rate, so the output is smooth.

**Per-pod or global.** A global bucket in Redis is exact but adds a round trip and a dependency to every join at the worst moment, and the limiter key itself becomes a hot key. Per-pod buckets are free and wrong by the load-balancing skew. Choose per-pod, with the per-pod rate **derived**: `global budget / live pod count`, recomputed when membership changes (from service discovery or a config push). The few percent of skew is absorbed by headroom.

**Where 5,000 comes from.** It must come from what is being protected: the live store's measured script throughput and the gateways' handshake capacity, minus the reserve for control traffic, divided by pods. A number nobody can derive is a number nobody will update.

**Instead of a fixed number:** an adaptive **concurrency** limit. Measure in-flight requests and latency against the store; increase the limit additively while latency is at baseline and cut it multiplicatively when latency rises (the idea behind TCP congestion control). It finds the real capacity, follows it when a shard is degraded, and needs no retuning after a hardware change. Keep a static token bucket as the upper bound, because adaptive limiters react only after latency has moved and a step from 6,000/s to 200,000/s moves faster than any feedback loop (24 goes deeper).

#### J3. Bulkheads

**The failure.** One pool, first come first served. At :00 thousands of joins occupy all 200 threads and fill the accept queue. The host's "admit" request is one request among thousands with no way to get ahead. The meeting that is running is degraded by meetings that have not started — precisely what non-functional requirement 2 forbids.

**Design.** Classify by what breaks if the work is delayed:

| Class | Isolation | Size (per pod, illustrative) | When full |
|---|---|---|---|
| In-meeting control | Dedicated semaphore, and ideally a dedicated deployment or port | 40 | Brief wait (50 ms), then fail; alert — this should never fill |
| Reattach / host join | Semaphore | 60 | 429/BUSY with short jittered retry |
| Guest join | Semaphore | 80 | Same, longer delay |
| Pre-join | Semaphore | 40 | Delay several seconds |
| List/search, reminder callbacks | Semaphore | 20 | Fail fast; callers retry later |

The sum can exceed the thread count; what matters is that no class can take everything.

**Semaphore or thread pool.** A semaphore bulkhead caps concurrency on the caller's thread: cheap, no handoff, propagates context, but cannot interrupt a call that hangs — so it must be paired with timeouts on every downstream call. A thread-pool bulkhead gives a separate queue and the ability to abandon a slow call, at the price of a context switch and a second place for requests to queue invisibly. Here every downstream call already has a timeout, so use semaphores (Resilience4j's `SemaphoreBulkhead` with `max-concurrent-calls` and a zero or tiny `max-wait-duration`, or the plain `Semaphore` in 4.2).

Semaphores inside one process do not protect the **accept** path: if the connector's threads are exhausted before the request is classified, the bulkhead never runs. So classification must be cheap and early (a filter keyed on path), and the strongest isolation is physical: in-meeting control goes over the already-open WebSocket to the gateway and never touches the join API's HTTP pool at all. That is the design in section 1.

**With virtual threads.** Threads stop being the scarce resource, so the implicit bulkhead (the pool size) disappears and nothing bounds concurrency unless you do. Semaphores become mandatory, not optional; thread-pool bulkheads become pointless (never pool virtual threads). What does not change: the downstream capacity being protected, the need for priorities, and timeouts. CPU-bound work such as signature checks and JSON still competes for the same cores, so a CPU-heavy class can starve others regardless of thread type — bound it too.

#### J4. State pattern with shared state

**The pattern** (section 2): one class per lifecycle phase, each implementing `onJoin(meeting, joiner)` and returning a `JoinDecision`. Settings (waiting room, join-before-host) are inputs, not states; `LOCKED` is a flag on `IN_PROGRESS` because it changes one answer, not the set of legal operations. Topic 01 covers the pattern's general benefits; the interesting part here is where it may be trusted.

**The staleness problem.** The State object decides from a snapshot. Between reading the snapshot and applying the decision, a thousand other joins may have landed. "Admit as guest, there is room" was true 2 ms ago.

**The line:**

- **Decided in Java (State pattern), from a possibly stale view:** anything where staleness only affects the *experience* — what the pre-join response tells the client to expect (admit, waiting room, wait for host), and cheap early rejections that cannot become false (`ENDED` is terminal; a wrong passcode is wrong). This keeps the rich, changing product rules — who counts as host, alternative hosts, domain restrictions, registration — in testable Java.
- **Enforced atomically in the store (the script):** the small set of **invariants** whose truth depends on concurrent arrivals — capacity, lock, waiting-room gating, exactly one host, placement epoch, reconnect identity — and the transition `WAITING_FOR_HOST -> IN_PROGRESS`, which thousands of joiners race to cause.

The script is deliberately dumb: a dozen comparisons on fields that Java wrote into `meta` at creation. Product rules never go into Lua; they are compiled down to flags (`waitingRoom`, `joinBeforeHost`, `capacity`) and a role in the ticket.

**Why not compare-and-set on a version (as in 01).** A trip has two or three writers and conflicts are rare, so optimistic retries are almost free. A 100,000-seat webinar at :00 has thousands of writers per second on one key. Every join bumps the version, so with N concurrent attempts one wins and N-1 retry: quadratic work, unbounded latency for the unlucky, and a retry storm against the busiest shard (03 makes the same argument for hot inventory rows). A server-side script is a pessimistic critical section that costs microseconds and involves no round trips while "locked". Use optimistic control where contention is low and a serialised server-side operation where it is high.

#### J5. Roster races

**Races:**
1. **Capacity (check-then-act across two round trips).** Fifty requests read `size = 999`, all pass, all insert: 1,049 in a room for 1,000. The window is the network round trip, and at :00 there are hundreds of concurrent attaches per webinar.
2. **Host.** Every request that read `size == 0` writes `hostPid`; the last writer wins and earlier "hosts" already told their clients they were host. Also, being first is not what makes someone the host.
3. **Reconnect.** A participant already present who reconnects is counted against capacity again (the `size` check precedes the idempotent `put`) and can be rejected from a full meeting they are in.
4. **Stale capacity.** The cached capacity never expires; a host upgrading the limit has no effect.
5. No sequence number, so the resulting roster events cannot be ordered.

**Fix.** The unit of atomicity is "one meeting's keys", and it must execute where the data lives: the script in 4.1, one round trip, serial per shard. Host comes from the ticket's role (decided from the directory), and `hostPid` is set only if absent. Capacity is read from `meta` inside the script. `HLEN` is O(1).

Alternatives and why not: `WATCH`/`MULTI` is optimistic and thrashes under contention (J4); a distributed lock around the Java code adds two round trips and a lock that can expire mid-section; `HSETNX` solves host but not capacity.

**The `computeIfAbsent` line.** `ConcurrentHashMap.computeIfAbsent` runs the mapping function while holding the lock on that hash bin. Putting a remote call inside it means:
- every other thread whose key hashes to the same bin — including threads asking for *different* meetings — blocks for the duration of the HTTP call; under a herd with a cold cache, large parts of the map stall behind slow fetches;
- if the remote call fails slowly, the stall lasts for the timeout;
- the documentation warns the function should be short and must not update the map; recursive updates can throw or hang.

On JDK 21–23 with virtual threads it is worse: the bin lock is a `synchronized` monitor, and a virtual thread that blocks on I/O while holding a monitor is **pinned** to its carrier. A handful of pinned fetches can occupy every carrier thread and freeze the whole application, not just the map (06 covers pinning; JDK 24 removed pinning on `synchronized`, but the bin stays locked either way).

Fix: a cache built for this (Caffeine's async loading cache stores a future per key, so concurrent callers for the same key share one fetch and nobody holds a lock during I/O), with expiry and refresh. Here, better still, the value is already in `meta`.

#### J6. Timers in the JVM

**Heap.** A scheduled task is a `ScheduledFutureTask` (about 70–90 bytes with its fields), the wrapped `Callable`/`Runnable` adapter, your reminder object (ids, offset, channel: 50–100 bytes), and a slot in the delay queue's array. Call it 200–250 bytes. 100 million reminders x 225 bytes = about **22 GB** of long-lived objects in one heap, all in the old generation, plus a binary heap whose every insert and removal is O(log n) under a single lock. Spread across 40 pods it is 0.5 GB each, but then which pod owns which timer?

**Deploy at 09:49.** Timers live in memory; a restart discards them. Rebuilding means scanning every future meeting at start-up, on every pod, during a deploy. Anything due while the pod was down is simply missed.

**Reschedule.** The task must be found and cancelled on whichever pod holds it — there is no index from meeting to task across pods — and cancelled tasks stay in the queue until their time unless removal on cancel is enabled, which is O(n) per removal in the delay queue. In practice stale reminders fire.

A hashed wheel timer (15) fixes insert and cancel cost, not durability or ownership. In-memory timers are right for short, loss-tolerant delays held by the process that needs them — such as a dispatcher holding a claimed reminder for the last few seconds — and wrong as the system of record.

**The cron on every pod.** 40 pods each select and send the same rows: 40 copies. A distributed lock (25) makes one pod the sender. Why that is still the wrong shape here:
- **Throughput:** 7 million reminders in one minute through one pod is 117,000/s of invitee expansion, validation and produce calls. One pod will not do it, and vertical scaling a singleton is a dead end.
- **Failure:** if the holder dies at 09:50:10, the lock's expiry (tens of seconds) plus restart is a visible fraction of the 60-second budget, and the successor does not know where the predecessor got to.
- **Granularity:** one lock makes the work all-or-nothing. The remedy is to make the *work items* claimable — many small buckets, each with its own lease and completion marker — so any number of workers proceed in parallel and a failure costs one bucket's lease. That is 4.4: 256 slots per minute, `SKIP LOCKED`, per-bucket lease. The lock in 25 answers "who runs"; partitioned claims answer "who does which part".

#### J7. [Staff] Deploys and capacity around the hour

**The join-service incident.** A rolling deploy with 25% surge and 25% unavailable, started at 09:56, means that at 10:00 a quarter of the old pods are gone or draining and their replacements are new: cold JIT (07), pools still filling unless readiness gates on warm-up (J1), empty local caches. Effective capacity at the peak second is perhaps 60–70% of nominal, at the one moment of the half-hour when 100% is needed. The new version was fine; the timing was the defect.

**Deploy policy:**
- No rollout step may begin or be in progress during **:53–:07 and :23–:37**. Pipelines enforce it; a rollout that reaches :53 pauses, with full capacity restored (surge pods kept, no pods terminating).
- Readiness includes warm-up (4.3); `maxUnavailable: 0` so capacity never dips below nominal.
- Canary analysis must include at least one top-of-hour before promotion — a build is not proven until it has seen a herd.
- The same windows apply to configuration pushes, feature-flag flips, database maintenance, certificate rotation and scale-in.

**Gateways.** Restarting a gateway disconnects 100,000 people from meetings in progress, and restarting many creates a reconnect storm of your own making (32). Deploy by **draining**:
- Mark the node "no new attaches". Existing connections stay.
- Most meetings end near :00 or :30, so most connections leave by themselves within an hour. Start drains just after a boundary (around :08), in small batches, with a cap on the fraction of the fleet draining.
- After a deadline (60–90 minutes), remaining connections are asked to migrate with a `REDIRECT` frame, spread over minutes with jitter; the client reattaches elsewhere with a higher `connGen` before closing the old socket, so the roster never shows a leave.
- A full fleet rollout therefore takes many hours. That is acceptable: the gateway should be thin, stable and rarely changed, with product logic in services that can deploy quickly.

**Capacity policy per tier:**

| Tier | Policy | Reason |
|---|---|---|
| Join API | Static for the business-day peak, stepped by time of day and weekday | Small fleet; herd every 30 minutes; reactive scaling is slower than the ramp |
| Gateways | Scheduled from the connection forecast (calendar-derived); scale-in only by drain | Load is concurrent connections, which change slowly and are predictable |
| Live store | Static, sized for peak scripts/s with headroom; resharding only in quiet windows | Scaling a stateful cluster during a herd is the worst time to move slots |
| Reminder dispatchers and senders | Scheduled: up before :45 and :15 | Load is known to the row |
| Kafka consumers | Static below peak, with a lag budget (K7) | Lag is acceptable |

Reactive autoscaling remains as a backstop with slow scale-in, and its scale-in is also forbidden in the freeze windows.

### Database, transactions, and Kafka

#### K1. Live meeting state

**Keys:** section 2. In Redis Cluster a multi-key script requires all keys in one slot; the hash tag `{<occId>}` guarantees that for one meeting's meta, roster, waiting room and event channel. Different meetings spread across slots.

**The atomic join:** 4.1. In one server-side step it validates placement epoch and state, handles reconnect by connection generation, applies lock, waiting room and capacity, adds the entry, assigns the host if none exists, starts the meeting if appropriate, increments `seq`, and publishes the event. Because scripts on one shard run serially, the order of `seq` values is the order of publication on that channel.

Keep scripts short and O(1): they block the shard while running. Sending the full roster to a new joiner is a separate, read-only call (and for webinars it is paged, K6).

**Why not PostgreSQL.** It would be correct: a row lock on the meeting, a count, an insert. But:
- Volume: about 1.4 million small writes per second at peak, each a durable, WAL-logged, replicated transaction, for data whose useful life ends with the meeting.
- Hot meetings: a large webinar serialises on one row lock with connection hold times of milliseconds, and the pool becomes the queue (03).
- Latency: the attach is on the click-to-in-meeting path; a script costs tens of microseconds server-side.
- Fan-out: there is no ordered publish attached to the commit.

What the relational store is for: the directory (durable, queried by owner, time and account) and the final attendance record.

**Durability, honestly.** Replication from primary to replica is asynchronous; a failover can lose the last few hundred milliseconds of writes. Append-only persistence with per-second fsync bounds loss on a full restart to about a second. That is acceptable **only** because the roster is a derived view: the ground truth for "who is in the meeting" is the set of open connections on gateways, and gateways can re-declare it (K2). The fields that are not derivable from connections — lock flag, waiting-room contents, who was made co-host mid-meeting — are small, change rarely, and are additionally journalled to Kafka by the gateway that executed the change; after a detected failover the meeting's host client also re-sends its view of those flags. State this limitation rather than claiming the store is durable.

#### K2. Ghosts and duplicates

**Liveness without per-participant heartbeats.** 30M participants heartbeating every 15 s is 2 million writes per second to prove that connections the gateway already knows are open, are open. Use **one lease per gateway**:

- Each gateway process has an id and an **epoch** that increases on every restart. It refreshes `gw:<id>` (value = epoch, TTL 15 s) every 5 s: 450 gateways x 0.2/s = 90 writes per second in total.
- Every roster entry records `gw` and `gwEpoch`.
- The gateway itself removes entries when a connection closes or fails its WebSocket ping (it notices within seconds).
- A small **reaper** service watches the gateway registry. When a lease expires or a gateway reappears with a higher epoch, the reaper takes the set `gwm:<gwId>:<oldEpoch>` (the meetings that gateway had participants in — maintained by the gateway before its first attach to a meeting, so it is a superset) and, per meeting, runs a script that removes entries whose `gw` and `gwEpoch` match the dead instance, bumping `seq` and publishing `LEFT` for each.
- The reaper waits about 10 s after expiry before removing, because most of those users are already reconnecting through another gateway; their reattach replaces the entry (new `gw`, higher `connGen`), and the reaper's match on the old gateway epoch then finds nothing to remove. Without the grace period every gateway restart produces a visible "left / joined" flap for 100,000 people.

Ghost lifetime: 15 s lease + 10 s grace = about 25 s worst case, typically less because clients reattach first. Do not rely on key-expiry notifications for this: they are delivered at most once and only when the key is actually reaped.

**Reconnect identity.**
- `participantId` is stable for a user-and-device within an occurrence (it is in the ticket), so a reconnect is recognised as the same participant. The same user on a second device is a different participant, deliberately.
- `connGen` is a number that increases with every connection attempt by that client (a client-side counter seeded from time). The attach script replaces an entry only with a **higher** generation; an attach with a lower one is a delayed duplicate and is rejected as `STALE_CONN`.
- Detach takes `(pid, connGen)` and removes only on an exact match. So when the old socket finally times out on the old gateway and that gateway issues its leave, the entry now carries the new generation and the leave is a no-op. This is the fencing-token idea applied to a single roster entry.
- Because a reattach does not pass through the capacity check, a flapping user is never locked out of a full meeting they are in.

**Healing after a failover.** Gateways detect a topology change or a regression (the `seq` returned by a script is lower than one they have seen for that meeting). Each gateway then **re-asserts** its live connections for the affected slots: the attach script with `reassert = 1` and the unchanged `connGen`. Present entries answer `ALREADY`; lost entries are re-added, bypassing capacity and gating because these people are already in the call. Entries for people who left during the lost interval are removed by the periodic reconciliation: every 30 s (jittered), each gateway compares, per meeting, the roster entries naming it with its actual connections and removes strays. Clients see a sequence discontinuity and request a snapshot. Convergence takes seconds and needs no human.

The principle to say aloud: **the store is a cache of facts owned by the gateways; every fact has an owner that can re-declare it and a lease that expires if the owner dies.**

#### K3. Meeting lookup at :00

**Pre-warm.** Every region runs a pre-warmer that, each minute, scans for occurrences starting 5–7 minutes ahead:

```sql
SELECT occurrence_id, meeting_id
  FROM meeting_occurrence
 WHERE status = 'SCHEDULED'
   AND start_at >= :from AND start_at < :to;
```

Served by `ix_occ_upcoming (start_at) INCLUDE (meeting_id) WHERE status = 'SCHEDULED'`:
- **Partial**: past and cancelled occurrences — the overwhelming majority of rows over time — are not in the index, so it stays small and hot. (Completed occurrences must be moved to `DONE` by the end-of-meeting consumer and a sweeper, or the partial index slowly becomes a full one.)
- **Range on the leading column**: one contiguous slice of the index per minute.
- **Covering**: the two columns needed are in the index, so it can be an index-only scan when the visibility map is current; the table is insert-heavy, so keep autovacuum aggressive on it.

1.8M occurrences in the busiest minute across 64 shards is about 28,000 rows per shard per scan. The pre-warmer then batch-reads the meeting rows by primary key, writes the cache entries, resolves placement, and creates live `meta` (create-if-absent). Spread over five minutes this is 6,000 occurrences per second fleet-wide — invisible. Stagger shards and add jitter so the pre-warmer does not become a herd of its own at :53:00.

Recurring meetings are materialised as occurrence rows on a rolling horizon (say 60 days) by a background job, so the pre-warmer never evaluates recurrence rules.

**Unpredictable meetings.** Instant meetings are created at the moment of use: the creation path writes the cache, the placement and the live meta directly (write-through), so the first joiner finds them warm. Personal rooms are static ids used at arbitrary times: cache-aside with a long TTL and single-flight loading (06, 16), plus pre-warming those used at this hour on previous days. Budget the lazy path explicitly and send a few percent of scheduled meetings through it on purpose so that it stays healthy (A5).

**A late edit.** The update commits in PostgreSQL with `version + 1` and an outbox row (01). The consumer:
- overwrites the cache entry only if the new version is higher;
- updates the live `meta` flags (waiting room, capacity) with a small script, also guarded by version.

Already-issued tickets do not carry the passcode, only the fact that the bearer was authorised when issued. Three options, by severity of the change: for cosmetic edits do nothing; for a passcode change, accept tickets issued before the change until they expire (10 minutes) — a reasonable default because those users did hold a valid credential; for security changes (meeting locked down, invitee removed), store a `minTicketIssuedAt` in `meta` and have the attach script reject older tickets, forcing a fresh pre-join. The ticket lifetime is the upper bound on staleness, which is the reason to keep it short.

#### K4. Placement as a compare-and-set

**Authoritative record and deciding write.** One row per occurrence in the owner region's PostgreSQL, created with `INSERT ... ON CONFLICT (occurrence_id) DO NOTHING` followed by a read of the row (A4). The primary key's uniqueness is the compare-and-set: concurrent proposers block on the index entry, one inserts, the rest insert nothing and read the winner. No isolation level above `READ COMMITTED` is needed. Do not do `SELECT` then `INSERT` — that is check-then-act.

**How others learn it.** `Resolve(occurrenceId)` to the owner region, answered from that region's cache; the result `(homeRegion, epoch)` is cached locally with a TTL of minutes. Because the pre-warmer decides at T-5 and pushes the result to all regions' caches (a small replicated stream), almost no join performs a cross-region call. A stale cache entry is safe, not just tolerable, because of the epoch.

**Moving a meeting's home.** Only the authority changes the row:

```sql
UPDATE occurrence_placement
   SET home_region = :newRegion, epoch = epoch + 1, decided_at = now()
 WHERE occurrence_id = :occ AND epoch = :expectedEpoch;
```

One row updated means the move happened; zero means someone else already moved it — read again.

**Fencing.** The epoch travels in the ticket and is stored in the live `meta` when the new home creates the meeting. It is checked in three places:
1. **Gateway**: a ticket whose home region is not this region is answered with `REDIRECT`.
2. **Attach script**: `meta.epoch` must equal the ticket's epoch, otherwise `STALE_PLACEMENT`. This is the check that matters, because it is atomic with the roster change.
3. **Meta creation**: create-if-absent carries the epoch; a region holding live state at a lower epoch than the current placement must treat it as dead — reject attaches, tell connected clients to move.

So if the old region was only partitioned, not dead, and still has participants connected, the split is bounded: nobody new can attach there with a current ticket, tickets expire within 10 minutes, and its gateways, on learning the new epoch through the replicated placement stream or from any client presenting a newer ticket, redirect their participants. A lease alone ("the old region stops after 30 s") would depend on clocks and pauses; the monotonic epoch checked at the point of mutation does not.

**Owner region down.** A pre-designated secondary region holds an asynchronous replica of the placement table and may act as authority only after the global region-health version says so. Its first act for any occurrence is an epoch bump past anything the old owner could have issued (add a large constant per health-version), so a decision lost in replication cannot collide with a new one.

#### K5. Seven million reminders in one minute

**Schema and claim:** sections 2 and 4.4. The shape:
- `reminder_due` rows are keyed by `(fire_minute, slot)`. 256 slots per minute; the busiest minute has 7M / 4 invitees = 1.75M occurrence rows, so about 6,800 rows per slot — a slot is a sub-second read by primary-key prefix.
- `reminder_bucket` has one row per minute-and-slot. Dispatchers claim buckets with `FOR UPDATE SKIP LOCKED`: each takes different rows, nobody waits, and the claim is a short transaction that commits before any work happens.
- A lease (`lease_until`) and an `attempt` counter make claims recoverable and fenced: marking `DONE` requires `claimed_by` and `attempt` to match, so a dispatcher that was paused past its lease cannot complete a bucket someone else re-claimed.
- 20 dispatchers x 4 slots per second claim the whole minute's 256 slots in about 3 seconds, two minutes ahead.

**Delayed delivery.** Kafka delivers as soon as a consumer polls. Options: (a) consumers that pause a partition until the head message is due — workable for uniform delays, and the mechanism behind retry topics (04), but one early-arriving far-future message blocks everything behind it; (b) keep the delay **out of Kafka**: the durable schedule is the table, the dispatcher claims two minutes ahead, prepares in memory, and produces each message at its release time; Kafka then only transports "send now" messages. Choose (b). The in-memory hold is at most two minutes and is covered by the bucket lease, so losing it loses nothing.

**Jitter is a feature.** "At 09:50:00" does not mean the same second for seven million people. Release at `target + hash(userId) % 45 s`: 7M / 45 s = about 155,000/s instead of an impossible instantaneous spike, within the 60-second requirement, and — this is the important second-order effect — it spreads the *clicks* that follow, softening the pre-join and join herd downstream. Email goes out earlier and over a wider window. The push providers' own limits and connection counts are a hard ceiling; size sender pods and provider connections for the jittered rate.

**Cancelled at 09:49:30.** The reminder row was written with the meeting's version. Cancelling or rescheduling does not hunt for reminder rows; it bumps the version and status in the directory (and a reschedule inserts a new reminder row through the outbox consumer). The dispatcher re-validates in bulk about 20 seconds before each release — `status = 'SCHEDULED'` and version equal — and drops anything stale. The remaining window is the last 20 seconds plus delivery; for that, the cancellation itself sends a push that replaces the reminder on the device (collapse identifiers on both major push services allow a later notification to supersede an earlier one).

**Dispatcher dies mid-bucket.** Its lease expires; another dispatcher re-claims with `attempt + 1`, re-reads the slot and releases **all** of it again, including reminders the dead one already produced. The sender's dedup key (`SET ... NX` with a two-day expiry, keyed by occurrence, user, offset and channel) turns the repeats into no-ops. If the dedup store is unavailable, fail open for push (a duplicate reminder is harmless) and closed for SMS (which costs money). Kafka redelivery after a consumer rebalance is covered by the same key.

Edge: a reminder inserted for a bucket that is already `DONE` or claimed (a meeting created at 09:49:50 for 10:00). The scheduling path checks: if the fire minute is within the claim horizon, send directly rather than insert.

**[Staff] Making the load disappear.** Most invitees have the app installed. When the client syncs its calendar it schedules a **local notification** on the device for each upcoming meeting and adjusts it when the meeting changes. No server send, no push provider, no herd, and it works offline. The server sends only to users without a recently synced device, and email. That removes the majority of the 7 million (the exact share depends on the install base). The server-side scheduler is still needed and still has to be correct, but it is sized for the minority. The general lesson of this whole topic: before scaling the system to serve a synchronised spike, ask who is synchronising it and whether they can do the work themselves, earlier, or not at all.

#### K6. Signalling event order

**How events get reordered or lost:**
1. **Publish outside the atomic step.** If gateways run the script and then publish the event themselves, two gateways handling sequence 41 and 42 can publish in either order.
2. **Reconnect interleaving.** The old connection's delayed `LEFT` is processed after the new connection's `JOINED` (K2) — a real reordering in wall-clock terms that only connection generations resolve.
3. **Pub/sub is at-most-once.** A gateway that reconnects to the store, or is slow, misses messages published meanwhile; nothing redelivers them.
4. **Slow client.** The gateway's outbound buffer for one client fills and events are dropped or coalesced (32).
5. **Two transports.** Roster events through one path and mute events through another have no mutual order.
6. **Store failover** rewinds `seq` (A5).

**Scheme:**
- **The script assigns `seq`** (per meeting, `HINCRBY` on meta) and publishes in the same atomic step, so publication order equals sequence order on that channel. Every state-changing control operation — mute, admit, lock, role change — goes through a script on the same key group, so all share one sequence.
- **Events are idempotent state assertions** ("participant P is muted = true as of seq 57"), not toggles. A duplicate or a late event with a lower `seq` than the client has applied for that participant is ignored.
- **Client rule:** apply `seq = last + 1`; if higher, buffer for about 200 ms; if the gap persists, send `RESYNC` and replace local state with the snapshot (roster plus current `seq`). Gateways apply the same rule to their own subscription and resync from the store.
- **Transports:** live events on the store's pub/sub (lowest latency, ordered, lossy — the `seq` makes loss detectable); the durable record on Kafka, produced asynchronously and ordered later by `seq` by whoever consumes it. Ephemeral signals are unsequenced and may be dropped.

**The 100,000-participant webinar:**
- **Roster deltas to everyone are quadratic.** At :00, 100,000 joins each announced to up to 100,000 clients is 10 billion deliveries. Attendees do not need each other's presence: send them a participant **count** on a timer (every few seconds), full roster events only to hosts and panellists, and let attendees query the list on demand with paging.
- **Snapshots are paged**, never one `HGETALL` of 100,000 entries inside a script.
- **The meeting is a hot key**: one shard handles all of its scripts. That is acceptable for attaches (a few thousand per second on one key), provided large webinars are placed with awareness so that several do not share a shard, and their channel is subscribed by many gateways. Fan-out to very large audiences is covered in 32 and 34.
- **Capacity is reserved in tranches** if a single key becomes the limit: gateways lease blocks of seats (for example 500 at a time) from the script and admit locally, returning unused seats. This trades a small amount of unused capacity for a large reduction in round trips, and is only worth the complexity at this size.

#### K7. [Staff] The event log behind the meeting

**Sizing.** At :00 leaves coincide with joins, because the previous slot's meetings end as the next begin. Peak second: about 200,000 joins + 200,000 leaves = 400,000 events/s x about 300 bytes = 120 MB/s. Window average: 140,000/s. With 256 partitions keyed by occurrence id that is under 0.5 MB/s per partition at the peak. A giant webinar concentrates on one partition (a few thousand events per second at its start) — tolerable; if it were not, key by `occurrenceId + pid % n` for attendance, which needs no cross-participant order.

**What consumers are sized for.** Not the peak second. Attendance and billing consumers sized for 100,000 events/s accumulate, over the 5-minute window, (140,000 - 100,000) x 300 s = 12 million events of lag, then drain at 100,000 minus the roughly 15,000/s mid-hour rate = 85,000/s, clearing in about 140 seconds. Maximum lag is a few minutes, twice an hour, for data consumed by reports. That is a deliberate lag budget; alert on lag **time** exceeding it (say 10 minutes) and on lag not returning to zero before the next boundary, which means the consumers are undersized for the hour rather than the second.

**Recording must not wait.** Kafka has no priorities within a topic, and a consumer cannot skip ahead to the important messages. Separate by **topic**: `meeting.lifecycle` carries only started/ended events (about 1.8M starts in the busiest minute = 30,000/s at its peak, a tenth of the attendance volume), has its own consumer group sized for its own peak, and its lag budget is seconds. The gateway that executes the transition `-> IN_PROGRESS` (it knows from the script's result) produces the lifecycle event. Two topics, two lag budgets, two capacity plans.

Make the trigger robust the standard way: the recording orchestrator is idempotent per occurrence, and it also runs a **level-triggered** sweep — every 15 seconds, query the live store for meetings `IN_PROGRESS` with auto-record set and no recorder assigned. The event makes it fast; the sweep makes it certain.

**Cutting the dependency.** The gateway produces to Kafka after the attach has been answered, from a bounded in-memory queue drained by a dedicated thread; the producer is configured with a short `max.block.ms` and bounded `buffer.memory`, so a broker problem can never block an event loop or an attach (06 covers producer backpressure). The live path — ticket, script, pub/sub — contains no Kafka call.

**Kafka down for ten minutes at 10:00:**
- Meetings start, run and end normally.
- Gateways' queues fill; overflow goes to a bounded local disk journal (sized for 15–20 minutes at peak) and is replayed in order on recovery. Consumers are idempotent by `(occurrenceId, pid, connGen, type)`, so replay duplicates are harmless.
- If a gateway dies with unsent events, those joins and leaves are missing from the stream. The backstop is a **meeting-end summary**: when a meeting ends, the final roster history kept in the live store (join and leave times per participant) is written once to durable storage, and the attendance pipeline reconciles against it. Billing uses the reconciled record, not the raw stream.
- Recording starts through the level-triggered sweep, a few seconds later than normal.
- Lost for good: only fine-grained events from gateways that crashed during the outage, for meetings whose summary also failed — a small, bounded, explainable set.

The design rule this answers: **anything a running meeting needs must not pass through a system that is allowed to lag.** Kafka is allowed to lag, so it gets everything that is allowed to be late.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Connection timeouts for a few seconds at :00 and :30, database idle | Elastic pool shrank in the quiet minutes; connections created one at a time under a step load | Fixed-size pool, keep-alive, readiness gated on a full pool; keep the database off the peak path |
| Limiter passes a spike then rejects for the rest of the second | Fixed-window refill | Continuous-refill token bucket with a small burst |
| Total admitted rate grows when the service scales out | Per-pod limit not derived from a global budget | Per-pod rate = budget / live pods; adaptive concurrency limit under a static cap |
| Rejected joins return as a bigger wave | 503 without delay; synchronised retries | 429/BUSY with server-jittered retry-after; client honours it |
| Hosts of running meetings time out when others join | One shared pool for all work | Bulkheads by class; control traffic on its own path; priority order control > reattach > host > guest > pre-join |
| 1,043 attendees in a 1,000-seat webinar; two hosts | Check-then-act across round trips | One atomic script per meeting key group |
| Map-wide stalls, frozen carriers on JDK 21 | Remote call inside `ConcurrentHashMap.computeIfAbsent` | Async loading cache; no I/O under a bin lock |
| Two half-meetings for one link | Each region decided placement locally | Single authority row per occurrence with an epoch; decide at T-5 |
| Participants stuck in the roster after a gateway dies | No liveness owner | Gateway lease + epoch, reaper with grace period |
| User listed twice or removed after reconnect | No connection identity | Stable participant id, monotonically increasing connection generation, conditional detach |
| Roster wrong after a store failover | Async replication lost recent writes | Gateways re-assert live connections; clients resync on sequence discontinuity |
| "Left" then "joined" for someone present; stuck mute icon | Events ordered by arrival | Sequence assigned and published inside the script; idempotent state events; gap triggers snapshot |
| Duplicate or missed reminders; scheduler cannot keep up | Cron on every pod, or one lock holder, or in-memory timers | Minute-and-slot buckets claimed with `SKIP LOCKED` and leases; jittered release; sender dedup key; on-device reminders |
| Incident at 10:00 after a "safe" deploy at 09:56 | Capacity reduced and cold at the peak | Freeze windows around :00 and :30; no capacity dip; gateways deployed by drain |
| Recordings start late at the top of the hour | Lifecycle events queued behind attendance events | Separate topic and consumer group; level-triggered sweep as backstop |
