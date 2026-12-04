# 18 — Solution: Ad Click Aggregation and Billing (Google)

Staff-level reference guide for `18-problem-ad-click-aggregation.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The redirect server stamps each click with a signed `click_id` and its own clock, and produces it to Kafka keyed by `click_id` so partitions are uniform. One stream job (Flink) deduplicates by `click_id` in off-heap keyed state with a TTL, then aggregates per ad per one-minute event-time window using incremental accumulators and a salted two-stage aggregation so that a single hot ad cannot stall the pipeline. Every output is a **total with a revision**, never a delta, so every sink is an idempotent "apply if newer" upsert. Late clicks inside the allowed lateness re-fire the window with a higher revision; later ones go to a side stream. The raw log is archived to a data lake, and an independent nightly batch job recomputes the truth; invoices use the reconciled numbers and differences become append-only adjustments.

Stream-processor API and configuration names below follow Flink 1.18–1.20; several were renamed in 2.x. Check the version you run.

---

## 1. High-level design

```
 Browser / app
      | click  (URL carries signed click token issued at ad-serve time)
      v
 +-----------------------------+        async produce, key = click_id
 | Click Tracker (redirect)    |------------------------------+
 | Spring Boot, stateless      |--> local spool on failure    |
 | verify token, stamp time,   |                              v
 | 302 to advertiser           |              +-------------------------------+
 +-----------------------------+              | Kafka  clicks.raw             |
                                              | 512 partitions, RF=3, 7 days  |
                                              +---+-----------------------+---+
                                                  |                       |
                         +------------------------+                       v
                         v                                   +------------------------+
 +--------------------------------------------+              | Archiver -> data lake  |
 | Stream job (Flink, RocksDB state)          |              | Parquet, hourly parts  |
 |  1 watermark: max event time - 30 s        |              +-----------+------------+
 |  2 dedup by click_id (state TTL 1 h)       |                          |
 |  3 join fraud verdict / drop invalid       |                          v
 |  4 stage A: window by (ad, salt), 1 min    |              +------------------------+
 |  5 stage B: merge salts by (ad, window)    |              | Nightly batch recompute|
 |     -> total + revision                    |              | (Spark / Flink batch)  |
 |  6 campaign running spend (keyed total)    |              +-----------+------------+
 |  late (> 10 min) -> clicks.late            |                          |
 +------+-----------------+-------------------+                          v
        | exactly-once    | at-least-once                    +------------------------+
        v                 v                                  | Reconciler             |
 +---------------+  +------------------+                     | compare, alert, write  |
 | clicks.agg.1m |  | campaign.spend   |                     | billing_adjustment     |
 +---+-------+---+  +--------+---------+                     +-----------+------------+
     |       |               |                                           |
     v       v               v                                           v
 +-------+ +--------------------------+  +-----------------+   +-------------------+
 | OLAP  | | Billing sink (Spring)    |  | Pacing service  |   | Invoicing         |
 | store | | PostgreSQL, sharded by   |  | max-merge spend |   | reconciled totals |
 | dash- | | advertiser: ad_minute_   |  | per campaign    |   | + adjustments     |
 | boards| | spend (revision upsert)  |  +-----------------+   +-------------------+
 +-------+ +--------------------------+
```

### Write flow

1. At ad-serve time the ad server issues a signed click token: `click_id`, `ad_id`, `campaign_id`, `advertiser_id`, bid price, expiry, HMAC.
2. The user clicks. The click tracker verifies the HMAC and expiry, stamps `server_ts`, calls `producer.send()` without waiting, and returns the 302. A failed send is written to a local spool that a background thread drains.
3. `clicks.raw` is consumed by two independent groups: the archiver (raw to Parquet, every event, no filtering) and the stream job.
4. Stream job: assign watermarks; dedup by `click_id`; drop clicks with an invalid fraud verdict; stage A counts per `(ad, salt)` per minute; stage B merges the salts and emits `(ad, window, clicks, cost, revision)` when the watermark passes the window end and again whenever a late click changes the total.
5. `clicks.agg.1m` is written transactionally. The OLAP store ingests it for dashboards. The billing sink upserts it into PostgreSQL with a revision guard.
6. A separate keyed operator emits running spend per campaign per day to `campaign.spend` every few seconds for pacing.
7. Nightly: batch recompute from the lake, compare with `ad_minute_spend`, write adjustments, mark the day reconciled. Invoices read reconciled totals.

### Read flow

- Dashboard: OLAP query over minute rows (recent) and hourly/daily roll-ups (older), filtered by advertiser.
- Pacing: in-memory or Redis lookup of the latest campaign spend total.
- Invoice: SQL over reconciled hourly roll-ups plus adjustments in PostgreSQL.

---

## 2. Low-level design

### Contracts

```
GET /c?t=<signed-click-token>                       (click tracker)
302 Location: <advertiser landing URL>              always, within 20 ms; logging failure never blocks the user

GET /v1/advertisers/{id}/ads/{adId}/clicks?from=...&to=...&grain=MINUTE|HOUR|DAY&groupBy=country,device
200 { "grain": "HOUR", "provisional": true,
      "rows": [ { "start": "2026-11-30T18:00:00Z", "clicks": 1840, "costMicros": 920000000, "country": "IN" } ] }

GET /v1/campaigns/{id}/spend?day=2026-11-30         (pacing; internal gRPC in practice)
200 { "campaignId": 77, "day": "2026-11-30", "costMicros": 4120000000, "asOf": "2026-11-30T18:04:07Z" }
```

Records:

```json
// clicks.raw  (key = clickId)
{ "clickId": "b3f1...", "adId": 4411, "campaignId": 77, "advertiserId": 9, "userKey": "h:9a2c...",
  "serverTs": 1796061851123, "region": "ap-south", "country": "IN", "device": "MOBILE", "bidMicros": 500000 }

// clicks.agg.1m  (key = adId)
{ "adId": 4411, "windowStart": 1796061840000, "campaignId": 77, "advertiserId": 9,
  "clicks": 1840, "costMicros": 920000000, "generation": 1, "revision": 3 }
```

`generation` identifies a pipeline run (bumped for a backfill, K8); `revision` increases each time the job re-emits a window.

### Schemas (PostgreSQL billing store, sharded by `advertiser_id`)

```sql
CREATE TABLE ad_minute_spend (
    ad_id          BIGINT      NOT NULL,
    window_start   TIMESTAMPTZ NOT NULL,
    campaign_id    BIGINT      NOT NULL,
    advertiser_id  BIGINT      NOT NULL,
    clicks         BIGINT      NOT NULL,
    cost_micros    BIGINT      NOT NULL,
    generation     INT         NOT NULL,
    revision       INT         NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ad_id, window_start)                 -- includes the partition key, as PostgreSQL requires
) PARTITION BY RANGE (window_start);                  -- daily partitions; dropped after 35 days

-- Roll-up job and reconciliation read by advertiser and time; covering, so they never touch the heap.
CREATE INDEX ix_ams_adv_time ON ad_minute_spend (advertiser_id, window_start)
    INCLUDE (campaign_id, clicks, cost_micros);

CREATE TABLE campaign_hour_spend (                    -- written by the roll-up job from closed minutes
    campaign_id    BIGINT      NOT NULL,
    hour_start     TIMESTAMPTZ NOT NULL,
    advertiser_id  BIGINT      NOT NULL,
    clicks         BIGINT      NOT NULL,
    cost_micros    BIGINT      NOT NULL,
    reconciled     BOOLEAN     NOT NULL DEFAULT FALSE,
    PRIMARY KEY (campaign_id, hour_start)
) PARTITION BY RANGE (hour_start);                    -- monthly partitions; kept for the audit period

CREATE TABLE billing_adjustment (                     -- append-only; see topic 02 for ledger discipline
    adjustment_id  VARCHAR(96) PRIMARY KEY,           -- deterministic: '<recon_run>:<campaign>:<hour>'
    campaign_id    BIGINT      NOT NULL,
    advertiser_id  BIGINT      NOT NULL,
    hour_start     TIMESTAMPTZ NOT NULL,
    delta_clicks   BIGINT      NOT NULL,
    delta_micros   BIGINT      NOT NULL,
    reason         VARCHAR(32) NOT NULL,              -- LATE_DATA | INVALID_CLICKS | REPROCESS | LOSS_CREDIT
    recon_run_id   VARCHAR(40) NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_adj_adv_time ON billing_adjustment (advertiser_id, hour_start);
```

OLAP store (ClickHouse shown; Pinot or Druid are equivalent choices):

```sql
CREATE TABLE ad_minute_agg (
    ad_id UInt64, window_start DateTime, advertiser_id UInt64, campaign_id UInt64,
    country LowCardinality(String), device LowCardinality(String),
    clicks UInt64, cost_micros UInt64, version UInt64        -- generation * 1e6 + revision
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (advertiser_id, ad_id, window_start, country, device);
```

### Key classes: Strategy for dedup

```java
/** What makes two clicks "the same click", and how long we remember. */
public interface DedupStrategy extends Serializable {
    String keyOf(Click c);          // state is partitioned by this
    Duration memory();              // how long a key is remembered
}

/** Technical duplicate: the same click_id seen again (retries, replays, double logging). */
public final class ClickIdDedup implements DedupStrategy {
    public String keyOf(Click c) { return c.clickId(); }
    public Duration memory()     { return Duration.ofHours(1); }
}

/** Business rule: one billable click per user per ad per interval. */
public final class UserAdIntervalDedup implements DedupStrategy {
    private final Duration interval;
    public UserAdIntervalDedup(Duration interval) { this.interval = interval; }
    public String keyOf(Click c) { return c.userKey() + '|' + c.adId(); }
    public Duration memory()     { return interval; }
}

/** One operator, any strategy. State lives in the state backend (RocksDB), not on the heap. */
public class DedupFunction extends KeyedProcessFunction<String, Click, Click> {
    private final DedupStrategy strategy;
    private transient ValueState<Boolean> seen;

    public DedupFunction(DedupStrategy strategy) { this.strategy = strategy; }

    @Override
    public void open(OpenContext ctx) {                      // open(Configuration) on older versions
        StateTtlConfig ttl = StateTtlConfig.newBuilder(strategy.memory())   // processing-time TTL
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .cleanupInRocksdbCompactFilter(1000)
                .build();
        ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Types.BOOLEAN);
        d.enableTimeToLive(ttl);
        seen = getRuntimeContext().getState(d);
    }

    @Override
    public void processElement(Click c, Context ctx, Collector<Click> out) throws Exception {
        if (seen.value() != null) return;                    // duplicate: drop (count it in a metric)
        seen.update(Boolean.TRUE);
        out.collect(c);
    }
}
// usage:  clicks.keyBy(strategy::keyOf).process(new DedupFunction(strategy))
```

A probabilistic variant (a Bloom filter per key group) can implement the same interface; see J5 for why it is not used on the billing path.

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Ingest log | Kafka, key = `click_id`, RF=3, `acks=all` | Durable, replayable, uniform partitions | **Key = `ad_id`**: skew stalls the pipeline (K1). **Write straight to object storage**: no low-latency stream. **Pub/sub without replay**: cannot reprocess |
| Stream engine | Flink with RocksDB state | Event-time windows, watermarks, allowed lateness, large keyed state off-heap, checkpointed exactly-once state | **Kafka Streams**: a sound choice for simpler topologies and has RocksDB stores and exactly-once; weaker tooling for late-data side outputs and for very large state rescaling. **Spring Kafka consumers with hand-rolled maps**: J1. **Spark micro-batch**: workable; latency floor and state handling are less comfortable at this size |
| Aggregate contract | Totals with `(generation, revision)` | Every sink is idempotent; replays and backfills are harmless | **Deltas**: any redelivery double-counts; needs a dedup record per delta |
| Dashboard store | Columnar OLAP (ClickHouse / Pinot / Druid) | Fast group-by over billions of rows; dimension slicing | **PostgreSQL**: fine for keyed billing reads, wrong for ad-hoc slicing over 576M rows/day. **Querying raw clicks**: 450 billion rows per 90 days (A1) |
| Billing store | PostgreSQL sharded by advertiser | Transactions for roll-ups, adjustments, invoices; audit | **OLAP store as system of record**: merge-time dedup and weak transactions are a poor base for money |
| Truth for invoices | Independent nightly batch over the lake | Catches late data, dedup misses, stream bugs, retroactive fraud verdicts | **Trust the stream alone**: no control. **Full Lambda serving layer**: two code paths to keep identical (A2) |
| Pacing feed | Running total per campaign, at-least-once, max-merge | Seconds-level freshness without transaction latency | **Transactional sink**: adds a checkpoint interval of delay for no benefit, because spend only grows |
| Heavy hitters | Salted two-stage aggregation for ads on a hot list | Removes single-subtask bottleneck | **More partitions / parallelism**: does nothing for one key |

---

## 4. Production code and configuration

### 4.1 Click tracker producer (Spring Boot)

```yaml
spring:
  kafka:
    producer:
      acks: all
      compression-type: lz4
      batch-size: 131072
      properties:
        enable.idempotence: true
        linger.ms: 5
        max.block.ms: 20            # never let a full buffer or missing metadata hold the redirect
        delivery.timeout.ms: 30000  # after this the callback fails and the click goes to the spool
        buffer.memory: 268435456
```

```java
public ResponseEntity<Void> click(@RequestParam("t") String token) {
    ClickToken t = tokens.verify(token);                        // HMAC + expiry; invalid => still redirect, do not log as billable
    Click c = Click.from(t, clock.millis(), region);
    try {
        kafka.send("clicks.raw", c.clickId(), c)
             .whenComplete((r, ex) -> { if (ex != null) spool.append(c); });
    } catch (RuntimeException ex) {                             // buffer full / metadata timeout past max.block.ms
        spool.append(c);
    }
    return ResponseEntity.status(HttpStatus.FOUND).location(t.landingUrl()).build();
}
```

The spool is an append-only local file drained by a background thread with the same `click_id`, so re-sends are removed by dedup.

### 4.2 Stream topology

```java
WatermarkStrategy<Click> wm = WatermarkStrategy
        .<Click>forBoundedOutOfOrderness(Duration.ofSeconds(30))
        .withTimestampAssigner((c, ts) -> c.serverTs())
        .withIdleness(Duration.ofMinutes(2));

DataStream<Click> valid = env.fromSource(kafkaSource, wm, "clicks.raw")
        .keyBy(Click::clickId)
        .process(new DedupFunction(new ClickIdDedup())).uid("dedup-click-id")
        .keyBy(c -> c.userKey() + '|' + c.adId())
        .process(new DedupFunction(new UserAdIntervalDedup(Duration.ofSeconds(30)))).uid("dedup-user-ad")
        .filter(c -> !fraud.isInvalid(c));                      // async lookup in the real job

OutputTag<Click> LATE = new OutputTag<>("late") {};

// Stage A: per (ad, salt). The salt is a deterministic function of the record, computed BEFORE keyBy.
SingleOutputStreamOperator<Partial> partials = valid
        .map(c -> c.withSalt(hotAds.contains(c.adId()) ? Math.floorMod(c.clickId().hashCode(), 16) : 0))
        .keyBy(c -> Tuple2.of(c.adId(), c.salt()), Types.TUPLE(Types.LONG, Types.INT))
        .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))     // Time.minutes(1) on older versions
        .allowedLateness(Duration.ofMinutes(10))
        .sideOutputLateData(LATE)
        .aggregate(new CountAndCost(), new ToPartial());        // incremental: two longs per key per window

partials.getSideOutput(LATE).sinkTo(lateClicksSink);            // clicks.late, for visibility; the lake has them anyway

// Stage B: merge salts, emit total + revision.
partials.keyBy(p -> Tuple2.of(p.adId(), p.windowStart()), Types.TUPLE(Types.LONG, Types.LONG))
        .process(new MergeSalts(Duration.ofMinutes(10))).uid("merge-salts")
        .sinkTo(aggSink);                                       // exactly-once KafkaSink, see 4.3
```

```java
public class CountAndCost implements AggregateFunction<Click, long[], long[]> {
    public long[] createAccumulator()            { return new long[2]; }
    public long[] add(Click c, long[] acc)       { acc[0]++; acc[1] += c.bidMicros(); return acc; }
    public long[] getResult(long[] acc)          { return acc; }
    public long[] merge(long[] a, long[] b)      { a[0] += b[0]; a[1] += b[1]; return a; }
}

/**
 * Each stage-A firing carries that salt's CURRENT TOTAL for the window, so a re-firing after a late click
 * REPLACES the salt's previous value. Summing firings would double count.
 */
public class MergeSalts extends KeyedProcessFunction<Tuple2<Long, Long>, Partial, AdMinuteTotal> {
    private final long latenessMs;
    private transient MapState<Integer, Partial> bySalt;
    private transient ValueState<Integer> revision;

    public MergeSalts(Duration lateness) { this.latenessMs = lateness.toMillis(); }

    @Override public void open(OpenContext ctx) {
        bySalt   = getRuntimeContext().getMapState(new MapStateDescriptor<>("bySalt", Types.INT, TypeInformation.of(Partial.class)));
        revision = getRuntimeContext().getState(new ValueStateDescriptor<>("rev", Types.INT));
    }

    @Override
    public void processElement(Partial p, Context ctx, Collector<AdMinuteTotal> out) throws Exception {
        bySalt.put(p.salt(), p);
        long windowMax = p.windowStart() + 60_000 - 1;
        if (ctx.timerService().currentWatermark() >= windowMax) {
            emit(p, out);                                       // late re-firing: publish the corrected total now
        } else {
            ctx.timerService().registerEventTimeTimer(windowMax);          // on-time: publish once, after all salts arrived
        }
        ctx.timerService().registerEventTimeTimer(windowMax + latenessMs + 60_000);   // cleanup
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<AdMinuteTotal> out) throws Exception {
        long windowMax = ctx.getCurrentKey().f1 + 60_000 - 1;
        if (ts == windowMax) {
            Iterator<Partial> it = bySalt.values().iterator();
            if (it.hasNext()) emit(it.next(), out);
        } else {                                                // cleanup timer
            bySalt.clear();
            revision.clear();
        }
    }

    private void emit(Partial any, Collector<AdMinuteTotal> out) throws Exception {
        long clicks = 0, cost = 0;
        for (Partial s : bySalt.values()) { clicks += s.clicks(); cost += s.costMicros(); }
        int rev = revision.value() == null ? 1 : revision.value() + 1;
        revision.update(rev);
        out.collect(new AdMinuteTotal(any.adId(), any.windowStart(), any.campaignId(), any.advertiserId(),
                                      clicks, cost, GENERATION, rev));
    }
}
```

### 4.3 Stream job configuration

```yaml
# Flink 1.18-era key names; check your version.
state.backend.type: rocksdb
state.backend.incremental: true
state.checkpoints.dir: s3://ads-flink/checkpoints/click-agg
execution.checkpointing.interval: 30s
execution.checkpointing.mode: EXACTLY_ONCE
execution.checkpointing.timeout: 10min
execution.checkpointing.min-pause: 10s
execution.checkpointing.tolerable-failed-checkpoints: 3
execution.checkpointing.unaligned: true          # barriers overtake buffered data under backpressure (J7)
taskmanager.memory.managed.fraction: 0.5         # RocksDB block cache and write buffers come from managed memory
state.backend.rocksdb.memory.managed: true
```

```java
KafkaSink<AdMinuteTotal> aggSink = KafkaSink.<AdMinuteTotal>builder()
        .setBootstrapServers(brokers)
        .setRecordSerializer(new AdMinuteTotalSerializer("clicks.agg.1m"))   // key = adId
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix("click-agg-g" + GENERATION)
        .setProperty("transaction.timeout.ms", "900000")   // > checkpoint interval + worst recovery time; must be
        .build();                                          // <= broker transaction.max.timeout.ms (default 15 min)
```

### 4.4 Billing sink: batch, collapse, sort, guarded upsert, then commit offsets

```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
      isolation-level: read_committed          # never see aggregates from aborted transactions
      max-poll-records: 5000
    listener:
      type: batch
      ack-mode: batch                           # offsets committed after the listener returns normally
```

```java
@Component
class AdMinuteSink {
    private static final String UPSERT = """
        INSERT INTO ad_minute_spend
               (ad_id, window_start, campaign_id, advertiser_id, clicks, cost_micros, generation, revision)
        SELECT * FROM unnest(?::bigint[], ?::timestamptz[], ?::bigint[], ?::bigint[],
                             ?::bigint[], ?::bigint[], ?::int[], ?::int[])
        ON CONFLICT (ad_id, window_start) DO UPDATE
           SET clicks = EXCLUDED.clicks, cost_micros = EXCLUDED.cost_micros,
               generation = EXCLUDED.generation, revision = EXCLUDED.revision, updated_at = now()
         WHERE (ad_minute_spend.generation, ad_minute_spend.revision) < (EXCLUDED.generation, EXCLUDED.revision)
        """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    @KafkaListener(topics = "clicks.agg.1m", groupId = "billing-sink", concurrency = "8")
    public void onBatch(List<AdMinuteTotal> batch) {
        // 1. One row per key: PostgreSQL rejects an upsert that touches the same row twice in one statement.
        Map<AdMinuteKey, AdMinuteTotal> latest = new HashMap<>();
        for (AdMinuteTotal t : batch) latest.merge(t.key(), t, (a, b) -> a.isNewerThan(b) ? a : b);

        // 2. Stable order: two consumers upserting overlapping keys cannot deadlock (see topics 02, 03).
        List<AdMinuteTotal> rows = latest.values().stream().sorted(AdMinuteTotal.BY_KEY).toList();

        // 3. One statement, one short transaction. Throwing here means offsets are not committed and the batch is redelivered.
        tx.executeWithoutResult(s -> jdbc.update(con -> {
            PreparedStatement ps = con.prepareStatement(UPSERT);
            ps.setArray(1, con.createArrayOf("bigint",      rows.stream().map(AdMinuteTotal::adId).toArray()));
            ps.setArray(2, con.createArrayOf("timestamptz", rows.stream().map(r -> Timestamp.from(r.windowStartInstant())).toArray()));
            ps.setArray(3, con.createArrayOf("bigint",      rows.stream().map(AdMinuteTotal::campaignId).toArray()));
            ps.setArray(4, con.createArrayOf("bigint",      rows.stream().map(AdMinuteTotal::advertiserId).toArray()));
            ps.setArray(5, con.createArrayOf("bigint",      rows.stream().map(AdMinuteTotal::clicks).toArray()));
            ps.setArray(6, con.createArrayOf("bigint",      rows.stream().map(AdMinuteTotal::costMicros).toArray()));
            ps.setArray(7, con.createArrayOf("int4",        rows.stream().map(AdMinuteTotal::generation).toArray()));
            ps.setArray(8, con.createArrayOf("int4",        rows.stream().map(AdMinuteTotal::revision).toArray()));
            return ps;
        }));
    }
}
```

In the sharded deployment the batch is first grouped by shard (`advertiser_id`), and each shard gets its own statement and transaction. A partial failure fails the listener; redelivery re-applies the shards that already committed, which the guard turns into no-ops.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Where to aggregate

**Raw scan.** Ninety days of raw clicks is 5e9 x 90 = 450 billion rows. Even with partition pruning by day and a sort key led by advertiser, one large advertiser's 2,000 ads could own tens of millions of clicks a day; the query touches billions of rows and the store must retain 225 TB of raw data in its hot tier (450e9 x 500 B). Good columnar engines can do this, but not at dashboard latency for millions of advertisers concurrently.

**Pre-aggregated.** Daily rows for 2,000 ads x 90 days = 180,000 rows, or about 900,000 with country and device breakdowns at 5 occupied combinations each. That is a millisecond query.

**Grains:**

| Grain | Purpose | Retention |
|---|---|---|
| Ad x minute (x country, device) | Recent dashboards, pacing diagnostics, the unit of billing truth | 35 days |
| Ad x hour, ad x day | Long-range dashboards | Hour: 13 months. Day: years |
| Campaign x hour | Invoicing, reconciliation | The audit period |
| Campaign x day running total | Pacing | Until the day closes |

Roll-ups are derived from **closed** minute rows (older than the allowed lateness), never accumulated independently, so there is one source for each number.

**Placement:** dashboards in the OLAP store; pacing in the pacing service's memory or Redis; billing in PostgreSQL. Keeping raw clicks in the lake (cheap, compressed columnar, roughly a fifth of the raw size) preserves the ability to answer questions nobody pre-aggregated and to recompute everything.

#### A2. Lambda versus Kappa

**Lambda:** a speed layer (stream) produces approximate, fresh results; a batch layer periodically recomputes exact results from the master data set; a serving layer merges them, with batch overwriting stream. Strength: batch is simple, complete, and easy to rerun. Weakness in practice: the same business logic (dedup rules, cost calculation, fraud filtering, time-zone handling) is implemented twice in two engines and drifts; every discrepancy becomes a debate about which is wrong; the serving merge is its own source of bugs.

**Kappa:** one stream job is the only implementation. Reprocessing means replaying the log through a new version of the job into a new output and switching over. Strength: one code path. Weaknesses: replay needs the log retained (or tiered to object storage) for as long as you may need to reprocess; replaying days of 5 billion events needs many times real-time capacity; and with no second computation you have **no independent check** on a pipeline that produces invoices.

**Choice:** Kappa for serving, plus a batch job as a **control** rather than as a serving layer. The stream job's output is what dashboards and pacing read. The nightly batch recomputes hour-level totals from the lake using deliberately simple logic (global dedup with no TTL, no watermarks) and is used to verify and to settle invoices (K7). Where the engine permits, share the aggregation and cost functions as a library so the two computations differ only in dedup horizon and completeness, not in business rules. This is honest about being a hybrid: it keeps Lambda's audit property without Lambda's merged serving path.

#### A3. The redirect path

**Do not wait for the acknowledgement.** With `acks=all` a produce round trip is typically a few milliseconds but its tail (leader election, a slow follower) is seconds; coupling the user's redirect to it breaks the 20 ms requirement and makes ad clicks fail when the analytics pipeline is unhealthy. `send()` is asynchronous; `max.block.ms` is set low so that even a full buffer cannot hold the request thread.

**Kafka down for five minutes.** The producer buffer fills (150 MB/s fleet-wide at peak; per pod, the 256 MB buffer lasts some seconds), sends fail or time out, and the callback appends each click to a local spool file. When Kafka returns, a background thread drains the spool. Those clicks arrive minutes late in event time: within the 10-minute lateness they re-fire windows; beyond it they are corrected by reconciliation. Because `click_id` is preserved, re-sends are harmless.

**What can still be lost:** clicks sitting in the producer's memory or not yet flushed to the spool when a pod dies (milliseconds of traffic per crash); a pod whose disk is lost before the spool drains. The error is **under-counting**: the advertiser is not charged for a click that happened. That is the right direction to fail for trust, but publishers lose revenue share, so it must be measured: the load balancer's access log gives an independent count of 302s per ad to compare with (K7).

Options to tighten further, with their cost: write to the local spool first and produce from the spool (every click survives a process crash; adds a local write to the hot path); or replicate the spool. Most platforms accept the small, measured loss.

#### A4. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Click tracker pod | None individually; loses its in-memory buffer | Stateless, many zones; spool |
| Token signing key | All clicks rejected or all forgeries accepted | Key rotation with overlap; verification failure still redirects the user |
| Kafka cluster | Redirects continue; clicks spool locally; everything downstream stalls | RF=3, `min.insync.replicas=2`, rack awareness; spool sized for tens of minutes |
| Archiver | Lake falls behind; reconciliation for that period waits | Independent consumer group; Kafka retention (7 days) is the buffer |
| Stream job (job manager, a task manager, checkpoint storage) | Aggregates stop; on restart the job resumes from the last checkpoint and catches up | High-availability job manager; checkpoints on durable object storage; spare capacity for catch-up at several times real time |
| A single hot subtask | Backpressure slows the whole job and holds the watermark for everyone | Salting (K2); alert on per-subtask busy time and watermark lag |
| Fraud verdict lookup | Job blocks or mis-classifies | Timeout and default to "valid, provisional"; batch applies final verdicts (a legitimate difference in K7) |
| Billing PostgreSQL shard | Sink for that shard's advertisers stalls; others continue | Replica failover; the topic buffers; redelivery is idempotent |
| OLAP store | Dashboards stale or down | Replicas; it is not on the money path |

**Stream job stuck for 20 minutes:**
- *Dashboards* show a gap and then fill in. Mark recent data "provisional" in the API. No correctness impact.
- *Billing* is unaffected in the end: nothing is lost, windows are computed by event time on catch-up, and invoices use reconciled data anyway.
- *Pacing* is the real casualty: spend stops updating while ads keep serving. The pacing service must detect staleness from the `asOf` timestamp and switch to **dead reckoning**: extrapolate spend from the last known spend rate, and move campaigns close to their budget into conservative throttling. When data returns, true spend replaces the estimate.
- *Catch-up:* 20 minutes of backlog at up to 300,000/s is 360 million events. With 3x headroom the job clears it in 10 minutes. Events are processed in event time, so results are the same as if there had been no outage, provided nothing in the job depends on wall-clock time. The dedup TTL does (it is processing-time); a duplicate pair that was an hour apart in real time is still an hour apart on catch-up, so this is safe for a short outage.

#### A5. Freshness versus correctness

| Output | Latency | Completeness | Can it change later? | Mechanism |
|---|---|---|---|---|
| Dashboard | Under 3 min | On-time data plus late data within 10 min | Yes; rows carry revisions and the API says "provisional" for recent windows | Transactional aggregate topic into an OLAP store with version-based replacement |
| Pacing | Under 10 s | Whatever has been seen so far | Monotonically increases during the day; replaced by truth for accounting | At-least-once running totals; receiver keeps the maximum |
| Billing | Hours to a day | Complete, globally deduplicated, final fraud verdicts applied | Only by explicit, auditable adjustment | Batch reconciliation; append-only adjustments |

The point to make: one pipeline cannot give all three properties to one number. Trying to make the dashboard number "final" forces a long watermark delay; trying to bill from the fast number forces you to pretend late data does not exist.

Latency budget for the dashboard path: up to 60 s for the window to end, 30 s watermark delay, up to 30 s for the checkpoint that commits the transaction, a few seconds for the sink. Worst case about 2 minutes for the first click of a minute, inside the 3-minute requirement. The two tunables that dominate are the watermark delay and the checkpoint interval.

#### A6. Budget pacing under lag

Over-delivery is roughly spend rate x information delay, once the true remaining budget hits zero:

- 10 s delay: 2 units/s x 10 s = 20 units beyond a remaining budget of 50, which is 40% of what was left (and a small fraction of a typical daily budget).
- 3 min delay: 2 x 180 = 360 units — more than seven times the remaining budget.

**Who pays:** the advertiser set a budget, so charging beyond it (past whatever tolerance the product terms state) is not acceptable. The platform absorbs the over-delivery as unbilled clicks, recorded as a credit adjustment. So pacing lag is a direct revenue leak, which is why it has its own fast path.

**Design so lag matters less:**
1. **Smooth pacing, not a cliff.** Spread the budget over the day: the ad server participates in auctions with a probability that falls as spend approaches the planned curve. A campaign spending 2 units/s with 50 left should have been throttled long before.
2. **Reserve against in-flight spend.** Treat `budget - spend - (rate x data age)` as the remaining budget. As data ages, the reserve grows automatically.
3. **Hard stop early**, for example at 95–98% of budget, sized from the campaign's recent peak rate and normal lag.
4. **Short-TTL budget state** on ad servers (a few seconds), pushed rather than polled when a campaign is exhausted.
5. **Count closer to the source for the stop decision.** Impressions served and expected click-through give a predicted spend that does not wait for clicks at all.

#### A7. [Staff] Multi-region

**(a) Mirror raw clicks to one region, aggregate once.**
- Simple: one job, global dedup for free.
- During a two-hour partition, the cut-off region's clicks do not arrive. The other regions' events keep advancing the watermark (the mirrored topic's partitions are idle, and idleness detection lets the watermark move on). When the link returns, two hours of clicks arrive, all far beyond the 10-minute lateness. Every one of them goes to the late side output and none reaches the dashboard or pacing. The published aggregates for that region's traffic are wrong for two hours of windows until the nightly batch corrects them. Without idleness detection the alternative is worse: the global watermark freezes and **no** window anywhere closes for two hours.
- Also: 150 MB/s of cross-region mirroring at peak, and the aggregation region is a single point of failure.

**(b) Aggregate per region, combine.**
- Each region runs the same job over its own clicks and emits rows that include `region` as a dimension: `(ad, window, region)`. The global number is the sum over regions at query time or in a small merge step.
- Watermarks are per region. A cut-off region keeps aggregating locally; its outputs queue and are mirrored when the link returns. They arrive as ordinary upserts for older windows — late in wall-clock terms, but each is a complete, correct total for its key. Nothing is dropped and nothing needs correcting. Dashboards show a temporary hole for that region; pacing must handle "one region's spend is stale" with the dead-reckoning from A4.
- Cost: dedup is regional. A click is served by one region, so technical duplicates stay local, but a client retry that fails over to another region can log the same `click_id` twice. This is rare; the global batch dedup removes it and the difference shows up as a small reconciliation adjustment.

**Choose (b).** It contains failures to the affected region, avoids mixing time domains with different delays under one watermark, and moves aggregates (megabytes) across regions instead of raw events. The general principle: a watermark is only meaningful for sources that share a delay distribution; do not put sources with independent failure modes under one watermark.

### Java, Spring Boot, and concurrency

#### J1. Dedup map on the heap

**Per-entry size** (compressed pointers, a 36-character UUID string):
- `String` object 24 B + its `byte[]` (16 B header + 36 B, padded) 56 B = 80 B
- boxed `Long` 16–24 B
- `ConcurrentHashMap.Node` 32 B
- table slot, amortised about 6 B at the default load factor

About 140 B per click.

**Per pod:**
- Average: 58,000/s x 3,600 s = 208 million ids in an hour across the fleet, 6.5 million per pod, x 140 B = about 0.9 GB.
- Peak hour: 300,000/s x 3,600 = 1.08 billion, 34 million per pod, x 140 B = about 4.7 GB of live, long-lived objects in an 8 GB heap, before the application's own needs.

**Failure sequence.** Every entry lives for an hour, so all of it is promoted to the old generation. As the peak approaches, old-generation occupancy passes the concurrent-marking threshold permanently; marking a graph of 100 million small objects is slow; the collector falls behind and falls back to full collections lasting many seconds. The eviction task makes it worse: `removeIf` walks 34 million entries every minute. Long pauses stop heartbeats and delay `poll()`, the consumer is evicted, and the group rebalances (topic 01, J7 and K6). Eventually `OutOfMemoryError` or the container is killed.

**Correctness bugs that exist with infinite heap:**
1. **State is not aligned with partitions.** After any rebalance, a partition moves to a pod whose map has never seen that partition's ids. Worse, if the topic is keyed by `ad_id`, the two copies of a `click_id` are in the same partition, but if it is keyed by anything else, they may be handled by different pods from the start. Either way duplicates pass.
2. **State is not durable.** A restart or deployment empties the map; every duplicate whose first copy preceded the restart is counted. With redelivery after the restart (uncommitted offsets), the pod re-processes records it had already forwarded and forwards them again.
3. Also: `putIfAbsent` followed by an asynchronous `send` is not atomic with the offset commit. A crash between them either loses the click (marked seen, never sent) or duplicates it. And eviction uses wall-clock time, which misbehaves during catch-up.

**Replacement:** keyed state in a stream processor (section 2): partitioned by the dedup key so the state moves with the key, stored off-heap in RocksDB, checkpointed atomically with input offsets and output, expired by TTL in compaction. If you must stay in plain consumers, an external store with `SET key NX EX 3600` works functionally but costs a network round trip per click (300,000 operations/s at peak, pipelined), about 1 billion keys of memory at peak, and still is not atomic with the offset commit.

#### J2. GC and windows

**Why it is a bad fit.** Generational collectors assume most objects die young and the rest live a long time. Window accumulators do neither: they live for the window length plus the watermark delay (60–90 s) and then all die together. At a high allocation rate, young collections happen every second or two; an accumulator survives the maximum number of young collections (15 by default) within about 30 seconds and is **promoted to the old generation shortly before it becomes garbage**. Every minute, a full window's worth of objects is promoted and then dies in the old generation, which is the expensive place to reclaim memory: G1 needs a concurrent marking cycle and then mixed collections to evacuate old regions. When promotion outruns that process, evacuation fails and G1 falls back to a full, stop-the-world collection. The live set is small (6 GB); it is the *churn through the old generation* that hurts. Window firing adds an allocation burst of its own (serialising every result at once).

**Confirm in the GC log** (`-Xlog:gc*,gc+age=trace`): the tenuring distribution shows large volumes surviving to the top age; old-generation occupancy is a sawtooth with a one-minute period; frequent "Pause Young (Mixed)"; "to-space exhausted" or "Pause Full"; promotion rate (MB/s) close to the allocation rate. Compare pause timestamps with window boundaries.

**Fixes:**
1. **Move state off the heap** (RocksDB state backend). State becomes serialised bytes in native memory; the heap holds only short-lived objects created while reading and writing state, which really do die young. Cost: every state access is a serialisation plus a lookup, several times slower per record than heap state, plus native memory to budget (block cache, write buffers) and compaction I/O.
2. **Keep heap state, use a concurrent collector** (generational ZGC on Java 21: `-XX:+UseZGC -XX:+ZGenerational`). Old-generation reclamation is concurrent, so the churn costs CPU and headroom instead of pauses. Cost: more memory headroom, some throughput, and allocation stalls if the heap is too tight.
3. **Make the objects die young or not exist.** Size the young generation so that the interval between young collections times the tenuring threshold exceeds the object lifetime (large young generation); use mutable primitive accumulators (`long[2]`) and avoid boxing so there are far fewer objects; never buffer raw events (J3). Cost: tuning that must be revisited when the window or load changes.

For this job, (1) is the choice because the dedup state (hundreds of millions of keys) cannot live on the heap regardless.

#### J3. Buffering versus incremental aggregation

A window function that receives an `Iterable` of all elements forces the engine to **store every event** in window state until the window fires. With incremental aggregation the state per key per window is one accumulator.

- Buffered: 300,000 clicks/s x about 90 s retained (window plus watermark delay) = 27 million events in state at any time; at about 300 B serialised that is roughly 8 GB of state, all of it written into each checkpoint cycle's delta. During allowed lateness the buffered events must be kept even longer (10 more minutes): 300,000 x 660 s = 198 million events, about 60 GB.
- Incremental: about 400,000 active ad-minutes x 16 B of accumulator, with a few windows open = tens of megabytes.

The ratio is roughly the average number of clicks per key per window, hence "100-fold".

**The hot task:** the 8% ad has 24,000 x 60 = 1.44 million events in one window. At window close, the function iterates all of them in a single call on one thread, deserialising each from state; processing for every other key on that subtask stops meanwhile, backpressure builds, and with heap state it may simply run out of memory.

**Correct construction:** `aggregate(AggregateFunction, ProcessWindowFunction)`. The aggregate function folds each event into the accumulator on arrival; the window function receives only the single result and adds window metadata (section 4.2).

**Non-additive metrics:** unique users cannot be a counter, and exact distinct requires remembering every user. Use a mergeable sketch such as HyperLogLog as the accumulator: a fixed few kilobytes per key gives about 1–2% error, and sketches merge across salts, windows, and regions (roll-ups merge sketches; they do not add counts). Billing metrics must stay exact; sketches are for reach-style reporting only.

#### J4. High-cardinality dimensions

Aggregation compresses data only if many events share a key. The number of occupied keys in a minute is bounded above by the number of events in that minute (18 million at peak) and below by the number of distinct ads (400,000).

- `(ad, country, device)`: an ad's clicks concentrate in a few combinations; perhaps 5 occupied per ad: 2 million keys per minute. Compression 9:1 at peak.
- Add `browser` (about 20 families): maybe 6–8 million keys per minute. Compression about 2–3:1.
- Add ZIP code and the raw user-agent string (effectively unbounded: version numbers, device models): almost every event has a unique key. **The limiting case is one key per event**: state per window equals the raw event volume, the sink receives 300,000 rows/s (5 billion rows/day into a store sized for 576 million), every row is wider than the raw event was, and the "aggregate" table is a slower, more expensive copy of the raw log. The billing database falls over first; then checkpoints, because state size tracks event volume.

**Metric:** the **compression ratio**, output rows per window divided by input events per window (or its inverse). Alert when output/input rises above a threshold such as 0.3, and track distinct keys per window per dimension.

**Guardrails:**
- An allow-list of dimensions with **bounded, enumerated** values; normalise before keying (user agent to browser family and major version; ZIP to region).
- A per-ad cap on distinct dimension combinations per window with an `OTHER` bucket for the overflow, so totals stay exact while the tail is collapsed.
- Separate jobs or outputs per cube rather than one key with every dimension, so billing's `(ad, minute)` aggregate is never affected by a reporting change.
- Schema review for any change to an aggregation key.

**Arbitrary slicing** belongs in the OLAP store over lightly aggregated or sampled raw data, where a new dimension is a column and a query-time `GROUP BY`, with query cost limits per advertiser.

#### J5. Strategy for deduplication

**The abstraction** (section 2): a strategy defines the identity key and how long it is remembered; one operator applies any strategy. Implementations:

| Strategy | Key | Memory | Catches |
|---|---|---|---|
| `ClickIdDedup` | `click_id` | 1 hour | Client retries, tracker double logging, spool re-sends, mirror re-sends, replayed records |
| `UserAdIntervalDedup` | `(user, ad)` | 30 s (policy) | A user clicking the same ad repeatedly: billable once |
| Batch global dedup | `click_id` over the whole day | Unlimited (it is a batch `GROUP BY`) | Anything the stream's TTL missed |

Delivery-level duplicates inside the pipeline (a consumer redelivering after a restart) are not handled by a strategy at all; checkpointing handles them (K4). The value of the pattern is that the policy question ("what counts as the same click?") is separated from the mechanism (keyed state with TTL), strategies can be chained, and a new rule (per-IP limits, per-device limits) is a new class with its own tests.

**Bloom filter.** A Bloom filter has false positives and no false negatives: it sometimes says "seen" for an id that is new. In dedup that **drops a valid click**. The advertiser is under-charged (they will not complain), but the platform loses revenue and the publisher loses their share, on a random subset of clicks, and the error rate rises as the filter fills. A 1% false-positive rate is 50 million lost clicks a day. Standard Bloom filters also cannot expire entries, so you need rotating generations. It is acceptable for metrics where small undercounting is tolerable and state is the binding constraint (dashboards of impressions, say), or as a **pre-filter** in front of exact state ("definitely new" skips the lookup). It is not acceptable as the only dedup on the billing path, and at about 50 B per key in RocksDB the exact state for an hour (about 50 GB at peak across the cluster) is affordable.

**How long to keep state.** Long enough to cover the realistic gap between copies: client and producer retries are seconds; spool drains and mirror re-sends are minutes. One hour covers these with margin. State size is rate x TTL, so each extra hour costs up to 1.08 billion keys at peak. The TTL is in processing time, so it measures how far apart the copies *arrive*. Duplicates that arrive further apart (a batch re-sent three hours later after an operator error) pass the stream and are removed by the nightly global dedup, appearing as a negative adjustment (K7). Monitor the duplicate rate found by batch but missed by stream; if it grows, lengthen the TTL or fix the source.

#### J6. The sink consumer

**Why 5,000 records take 5 seconds with `saveAll`:**
- For an entity with an assigned (non-generated) id, `save` cannot tell new from existing, so it calls `merge`, which issues a **`SELECT` per entity** to load the current row.
- Then an `INSERT` or `UPDATE` per entity at flush. JDBC batching is off unless `hibernate.jdbc.batch_size` is set, and is disabled outright for `IDENTITY`-generated ids.
- So about 10,000 statements, each a network round trip of about 0.5 ms: 5 seconds. Add dirty checking over a persistence context holding 5,000 managed entities.
- It also has no revision guard: a redelivered older revision overwrites a newer one, and two consumers racing on the same key produce lost updates.
- The connection is held for the whole 5 seconds (topic 01, J1).

**Rewrite** (section 4.4): bypass the ORM for this path. One multi-row upsert per batch using array parameters and `unnest`: one round trip, tens of milliseconds for 5,000 rows. An alternative is `JdbcTemplate.batchUpdate` with the driver's batched-insert rewriting enabled (`reWriteBatchedInserts=true` on the PostgreSQL driver); check that your driver version rewrites statements with an `ON CONFLICT` clause before relying on it.

**Before sending the batch:**
1. **Collapse to one row per key**, keeping the highest `(generation, revision)`. PostgreSQL raises "ON CONFLICT DO UPDATE command cannot affect row a second time" if one statement proposes the same key twice, and a batch at a minute boundary often contains two revisions of a window.
2. **Sort by key**, so concurrent batches touching overlapping rows lock them in the same order and cannot deadlock.
3. **Group by shard.**

**Commit order: database first, then offsets.** If the transaction commits and the process dies before the offset commit, the batch is redelivered and the guard makes it a no-op. In the other order (offsets first), a crash after the offset commit and before the database commit loses the batch permanently; nothing will redeliver it. At-least-once delivery plus an idempotent write is the pattern; the offset is never the dedup mechanism (topic 01, K5).

Sizing: 400,000 records/minute is about 6,700/s on average but arrives mostly in a burst as windows close; 8 listener threads x one 5,000-row statement every 50–100 ms gives far more headroom than needed, with one connection per thread.

#### J7. [Staff] Checkpoints under backpressure

**Why checkpoints slow down.** A checkpoint is triggered by injecting barriers at the sources; each operator snapshots its state when the barrier reaches it. With aligned checkpoints, barriers travel **in the data stream, behind the records already buffered**. Under backpressure those buffers are full and drain slowly (the hot subtask is the bottleneck), so the barrier takes minutes to cross the job, and an operator with several inputs must also wait for the barrier on every input, blocking the fast ones meanwhile. Checkpoint duration becomes a function of backlog, not of state size.

**Why the output goes silent.** The exactly-once sink writes records inside a Kafka transaction and commits it only when the checkpoint that covers those records completes (two-phase commit: pre-commit at the snapshot, commit on the completion notification). No completed checkpoint means no commit. A `read_committed` consumer cannot read past the first open transaction (the last stable offset), so it sees **nothing new**, although the job is processing and the partition's end offset is advancing. Monitoring by "is the job running" or by log-end offset misses this; monitor time since the last completed checkpoint and consumer-visible freshness.

**The transaction timeout danger.** If a transaction stays open longer than the producer's `transaction.timeout.ms`, the broker aborts it. If the checkpoint had already pre-committed that data and then completes (or the job restores from it), the job believes the data was published, but the broker has discarded it: **silent data loss** in the output. Hence the rule: `transaction.timeout.ms` must exceed the checkpoint interval plus the longest time a checkpoint can take plus the longest recovery time, and the broker's `transaction.max.timeout.ms` (15 minutes by default) must be raised to allow it. The opposite cost: long-lived open transactions hold back every `read_committed` consumer of those partitions.

**Changes:**
1. Remove the cause: salt the hot key (K2) so there is no sustained backpressure.
2. **Unaligned checkpoints**: barriers overtake buffered records, and the in-flight buffers are persisted as part of the checkpoint. Checkpoint time is decoupled from backlog, at the cost of larger checkpoints and more I/O. (Buffer debloating reduces in-flight data as a complementary measure.)
3. Size the transaction timeout to the checkpoint timeout with margin, and alert on consecutive failed checkpoints well before that limit.
4. Decide what happens when checkpoints keep failing: `tolerable-failed-checkpoints` bounds how long the job limps before restarting.
5. For outputs that do not need transactions (pacing), use at-least-once so their freshness is independent of checkpoint health.

### Database, transactions, and Kafka

#### K1. Partition key for the raw topic

| Key | Distribution | Consequence |
|---|---|---|
| `ad_id` | Heavily skewed: a few ads carry a large share | Hot partitions; but all of an ad's clicks are co-located |
| `click_id` | Uniform | No hot partition; duplicates of a click are co-located (useful); grouping by ad happens in the job |
| `user_id` | Mostly uniform; bots and shared identifiers create hot users | Useful for per-user rules; no benefit for per-ad aggregation |

**With `ad_id`:** at peak, the average partition carries 300,000 / 512 = 586 clicks/s. The partition holding the 8% ad carries 24,000/s plus its share of the rest: about **41 times the average**, 12 MB/s on one partition. A source subtask and the operators behind it that handle, say, 15,000 records/s fall behind by 9,000/s: 540,000 records of lag per minute, growing for as long as the event lasts. Adding partitions or consumers does not help; one key maps to one partition.

**Why everyone is delayed.** An operator's watermark is the **minimum** of the watermarks of its inputs. The lagging partition's event time is minutes behind real time, so the watermark of the whole job is minutes behind. Windows fire when the watermark passes their end, so the one-minute aggregate for *every* ad waits for the slowest partition. One popular ad delays all dashboards and pacing. (If you "fix" this with idleness or by ignoring the slow partition, its events become late and are dropped from their windows instead.)

**Choose `click_id`.** Partitions are uniform, the two copies of a duplicated click land in the same partition in order, and skew is dealt with once, inside the job, where salting is possible (K2). The archiver also benefits from uniform partitions.

#### K2. Hot key inside the stream job

Grouping by `ad_id` sends all of an ad's records to one parallel subtask. For the 8% ad that subtask must process 24,000 records/s of state updates while its peers do a few hundred; it becomes the bottleneck, and backpressure propagates upstream to every source (which is the watermark problem again).

**Two-stage aggregation** (section 4.2):
1. **Stage A:** key by `(ad_id, salt)` with `salt` in `0..15`. The hot ad's load is split across 16 subtasks, each producing a partial count per window.
2. **Stage B:** key by `(ad_id, window)` and combine the partials. Its input rate is at most 16 records per ad per window firing, so there is no hot spot.

This works because count and sum are **associative and commutative**: partial sums can be combined in any grouping.

**Traps:**
- **The salt must be deterministic.** The engine evaluates the key selector more than once per record (to route it and again to scope state); a random salt inside the selector gives inconsistent keys and corrupt or failing state access. Compute the salt from the record (`hash(click_id) mod 16`) in a step before `keyBy`.
- **Re-firings.** With allowed lateness, stage A emits the same `(ad, salt, window)` again with an updated total. If stage B sums everything it receives, it counts the first total twice. Stage B must **replace** the previous value for that salt (the `MapState<salt, partial>` in `MergeSalts`) or stage A must emit deltas. This is the most common bug in salted aggregations.
- **Non-additive metrics.** Distinct counts cannot be summed across salts (the same user appears under several salts). Use mergeable sketches, or salt by the distinct dimension (`hash(user)`) so each user falls under exactly one salt.
- **Cost for cold keys.** Salting every ad multiplies state and output for the long tail (an ad with 5 clicks becomes up to 5 partial rows). Salt only ads on a **hot list** (maintained from the previous minutes' counts and broadcast to the operator); everything else uses salt 0. The list can change between windows safely because stage B merges whatever salts exist.
- **Emission timing.** Stage B should publish once per window, after all salts have reported, not once per salt. Registering an event-time timer for the window's end does this: stage A's results for a window are emitted before the watermark that triggered them is forwarded.

SQL-based stream jobs get the same effect from local-global (two-phase) aggregation with mini-batching, which pre-aggregates before the shuffle.

#### K3. Watermarks and late events

A watermark of time `T` is the job's assertion that no more events with timestamp at or before `T` are expected. Here `T` = maximum `server_ts` seen minus 30 s, per partition, minimum across partitions.

**Three minutes late.** Its window has already fired (the watermark passed the window end 2.5 minutes ago) but is still inside the 10-minute allowed lateness, so the window's state is still held. The click is added and the window **fires again** with the updated total; stage B emits it with `revision + 1`; sinks replace the old row. The dashboard number for that minute changes.

**Twenty minutes late.** The window's state was discarded at window end plus 10 minutes. The click is not counted by the stream; it goes to the late side output (`clicks.late`). It is still in the lake, because the archiver takes everything from `clicks.raw` regardless of lateness. The nightly batch includes it, and the difference becomes a `LATE_DATA` adjustment. The size of the late stream is a key health metric.

**Idle partition.**
- *Without idleness detection:* that partition's watermark stops advancing; the minimum across partitions stops; **no window in the job fires** until data resumes. Dashboards and pacing freeze because of one quiet partition.
- *With idleness detection* (`withIdleness(2 min)`): after two minutes without records the partition is excluded from the minimum and the watermark advances on the others.
- *Hidden cost:* "idle" means "no records arrived", which is also what a stalled partition looks like. If the partition was unreadable (leader election, a stuck fetch) rather than empty, its backlog arrives after the watermark has moved on. Everything in it that is older than the allowed lateness is dropped to the late stream. Idleness trades a stall for possible data lateness. Keep the idleness timeout longer than normal broker failovers, alert on partitions marked idle while the topic is busy, and consider watermark alignment across sources (available in recent versions) to stop fast sources running far ahead.

**Choosing the numbers.**
- *Out-of-orderness bound (30 s):* measure the distribution of (arrival order delay) in production and pick a high percentile (99.5% of events within 30 s). Cost: every result is delayed by this amount. Too small: many events are "late", causing re-firings and revisions. Too large: stale dashboards.
- *Allowed lateness (10 min):* covers events that are late but should still be reflected in the stream (spool drains, brief network trouble). Cost: window state is held 10 minutes longer (cheap here: accumulators are tiny) and consumers must handle revisions. Beyond this, corrections belong to batch.
- Rule: the watermark handles ordinary disorder, allowed lateness handles ordinary incidents, batch handles everything else.

**Why the server's clock.** Device clocks are wrong by seconds to years and are under the user's control. The click reaches the redirect server synchronously, so `server_ts` is trustworthy, monotonic enough across servers with clock synchronisation, and makes lateness purely a property of the platform's own pipeline, which can be measured and bounded. (Offline-recorded events, as in topic 33, do not have this luxury.)

#### K4. What exactly-once covers

**The guarantee.** Each input record affects the job's **state** and its **committed output** exactly once, even across failures. Mechanism: periodic checkpoints capture, atomically, the source offsets, all operator state, and the sink's pending transaction. Output is written in a Kafka transaction that is committed only when the checkpoint completes. On failure the job restores the last checkpoint: offsets rewind, state rewinds to match, and output produced after that checkpoint was in an uncommitted transaction, which is aborted. The replay regenerates it. Consumers reading with `read_committed` never see the aborted records.

**Not covered:**
1. **Upstream duplicates.** Two distinct records in `clicks.raw` describing the same click (a tracker retry after a timeout, a double log) are two inputs. Each is processed exactly once and counted. Only application-level dedup by `click_id` fixes that.
2. **Business duplicates.** A user double-clicking is two real events.
3. **Consumers that ignore the contract.** A reader with the default `read_uncommitted` sees records from aborted transactions.
4. **Anything after the output topic.** The billing sink writing to PostgreSQL is outside the transaction; its correctness comes from the idempotent upsert (K6).
5. **Side effects from inside operators** (calling a service, writing to a store): these are repeated on replay.
6. **Loss before the log** (A3) and **data aborted by a transaction timeout** (J7).
7. **Events that arrive later than the allowed lateness:** processed exactly once, into the late stream.

**Latency.** Output becomes visible only at checkpoint completion, so the checkpoint interval (30 s) is added to the worst-case freshness, and a failed checkpoint adds another interval. That is why the pacing output does not use it.

**Revisions with an at-least-once sink.** Suppose the job has published revisions 1–5 for a window, revision 5 being the total after four late re-firings, and then fails and restores a checkpoint taken at revision 2. State (including the revision counter) rewinds to 2. On replay, the late events may arrive grouped differently relative to watermarks (interleaving across partitions is not deterministic), so the job might reach the same final total in two re-firings: revisions 3 and 4. With an at-least-once sink, the pre-failure revisions 3–5 were already delivered. The database holds revision 5; if pre-failure revision 5 was emitted before the last late click, its total is incomplete, and the post-recovery final (revision 4, correct) is **rejected by the guard because 4 < 5**. The row is wrong permanently.

**Preventions:**
1. **Transactional sink** (chosen for `clicks.agg.1m`): pre-failure revisions 3–5 were never committed, so consumers never saw them, and revision numbers are consistent with state.
2. **A guard that is monotone in the value, not in a counter.** For quantities that only grow (clicks and cost within a window, before fraud removal; campaign spend within a day), the sink keeps the **maximum**: `WHERE existing.clicks < EXCLUDED.clicks`. Any redelivery or reordering converges to the largest total. This is what `campaign.spend` uses with an at-least-once sink. It is invalid for values that can decrease, which is why retroactive removals go through adjustments instead of re-emitted windows.

#### K5. Duplicate taxonomy

| # | Where | How one click becomes two | What stops it |
|---|---|---|---|
| 1 | User | Double-click, back-and-click-again within seconds | `UserAdIntervalDedup` (business rule) |
| 2 | Browser / network | Request retried, link prefetch or preview fetches the click URL | Same `click_id` in the token: `ClickIdDedup`. Bot and prefetch traffic also filtered by user agent and fraud verdict |
| 3 | Fraud | Replaying a captured click URL | Token expiry and HMAC; `click_id` dedup; fraud scoring |
| 4 | Click tracker | Send times out, callback fails, click is spooled, but the original send actually succeeded | Same `click_id`: `ClickIdDedup` |
| 5 | Producer | Batch retried after a lost acknowledgement | Idempotent producer (`enable.idempotence=true`) |
| 6 | Mirroring / operations | A range of the topic re-mirrored or re-published | `ClickIdDedup` within the TTL; batch global dedup beyond it |
| 7 | Stream job | Restart re-reads input from the last checkpoint | Checkpointed state and offsets restored together |
| 8 | Stream job output | Results emitted before a failure and again after | Transactional sink plus `read_committed` |
| 9 | Late re-firing | Window total emitted again after a late click; a consumer adds both | Totals, not deltas; stage B replaces per-salt values; sink replaces by revision |
| 10 | Billing sink | Batch redelivered after a rebalance or crash | Guarded upsert (idempotent) |
| 11 | Roll-up job | Hourly roll-up run twice or re-run after late data | Roll-up recomputed from minute rows and written as an upsert of the total |
| 12 | Backfill | Corrected results added on top of old ones | `generation` in the guard replaces rather than adds (K8) |
| 13 | Region failover | Client retry lands in a second region | Batch global dedup; adjustment |
| 14 | Adjustments | Reconciliation run twice | Deterministic `adjustment_id` primary key |

Being able to produce this table, and to say which layer owns each row, is the Senior/Staff divide for this problem.

#### K6. Idempotent aggregate upserts

**Totals, not deltas.** "Add 5 clicks to ad 4411, minute 18:04" applied twice gives the wrong answer; "ad 4411, minute 18:04 has 1,840 clicks as of revision 3" applied any number of times, in any order, gives the right answer when the write keeps only the newest. Deltas require a dedup record per delta in the same transaction (the pattern of topic 01, K5), which at 576 million rows a day doubles the write volume; totals need no extra table. Totals also make reprocessing trivial: emit the corrected total with a higher generation.

**The guard** (section 4.4):

```sql
ON CONFLICT (ad_id, window_start) DO UPDATE SET ...
 WHERE (ad_minute_spend.generation, ad_minute_spend.revision) < (EXCLUDED.generation, EXCLUDED.revision)
```

Row comparison is lexicographic: a higher generation always wins; within a generation the higher revision wins. Under concurrent upserts of the same key, the second statement waits on the row lock and then evaluates the `WHERE` against the committed row, so the comparison is always against current data.

**Partition, index, expire:**
- Shard by `advertiser_id` (all of an advertiser's rows together for roll-ups and invoices). 576 million rows/day over 32 shards is 18 million rows/day per shard, about 210 upserts/s on average per shard — modest.
- Range-partition by day on `window_start`; drop partitions after 35 days (a metadata operation; no vacuum debt). Writes touch only the last one or two partitions, so their indexes stay in memory.
- Primary key `(ad_id, window_start)` serves the upsert. One secondary covering index `(advertiser_id, window_start) INCLUDE (...)` serves roll-up and reconciliation scans. No more: each index is paid on every upsert.
- Most upserts are plain inserts; revisions update the same row, creating dead tuples only for the small late fraction. Lower the fill factor slightly on the active partition if revision rates are high, to keep updates heap-only.
- Hourly roll-ups are computed from minute rows once the hour is past the allowed lateness and re-computed if a later revision touches that hour.

**Columnar equivalent.** In ClickHouse, a `ReplacingMergeTree(version)` table keeps, among rows with the same sorting key, the one with the highest version, deduplicating during background merges. Because merging is asynchronous, queries must not assume it has happened: aggregate with `argMax(clicks, version)` per key or use `FINAL`. Pinot offers upsert tables keyed by primary key with a comparison column; Druid typically re-ingests or compacts segments for the interval. Same idea in each: a versioned replace, not an increment.

#### K7. [Staff] Reconciliation

**What and how.** After a day closes (with a margin for stragglers), the batch job reads that day's raw clicks from the lake, deduplicates by `click_id` across the whole day, applies the business dedup rule and the **final** fraud verdicts, computes cost with the same shared function, and aggregates to `(campaign, hour)` and `(ad, hour)`. The reconciler compares these with roll-ups of `ad_minute_spend`:

- Grain: campaign-hour for money; ad-hour to localise problems; advertiser-day as the headline number.
- Thresholds: absolute and relative. For example, alert if any advertiser-day differs by more than 0.01% and more than a minimum amount; page if the global difference exceeds 0.05% or if differences are concentrated in one hour, region, or partition (a sign of an incident, not of noise).
- Every difference, however small, is written as an adjustment; thresholds govern alerting, not correction.

**Legitimate differences** (expected, small, explainable):
- Clicks later than the allowed lateness (stream dropped them to the late stream).
- Duplicates further apart than the dedup TTL, or across regions.
- Fraud verdicts that arrived or changed after the stream processed the click.
- Clicks recovered from spools after long outages.

**Illegitimate differences** (bugs or incidents):
- Business logic differing between the two implementations.
- Stream data loss (a transaction aborted by timeout, state lost in a bad restore, a sink bug).
- Double counting in the stream (a salted re-firing summed twice).
- Time-zone or window-boundary mismatches.

Classify adjustments by reason; the reason mix is itself a monitored metric. A rising `LATE_DATA` share says the lateness bound is wrong; anything unexplained is a bug to find.

**Truth and recording.** The reconciled batch number is the truth for invoicing, because it is complete and uses final verdicts. The stream rows are not rewritten. Differences are recorded as rows in `billing_adjustment` with a deterministic id (`run:campaign:hour`), so re-running a reconciliation cannot double-apply, and the audit trail shows the provisional number, the correction, and why (ledger discipline as in topic 02). `campaign_hour_spend.reconciled` is set when the hour is settled; invoicing reads only reconciled hours plus adjustments.

**What it cannot detect.** Both computations start from the same `clicks.raw`. A click that never reached the log (lost in a tracker crash, dropped by a misconfigured producer, rejected by a bad token-verification deploy) is missing from both, and the two agree perfectly on the wrong answer. Likewise a tracker bug that logs every click twice with different ids. Closing the gap needs a source that does not share the failure:
- **Load balancer or edge access logs** of 302 responses per ad per hour, compared with clicks logged.
- **Counters at the tracker** (clicks accepted, sends failed, spooled, drained), exported independently of Kafka.
- **Impression-side expectations:** click-through rate per ad should not jump discontinuously.
- **Advertiser-side signals:** landing-page visits reported by conversion tags.

Reconciliation is a control; a control is only as independent as its inputs.

#### K8. [Staff] Reprocessing

1. **Stop the bleeding.** Deploy the fixed cost function to the live job (a stateful upgrade from a savepoint). From now on new windows are right. The three bad days remain.
2. **Choose the source.** Three days is inside Kafka's 7-day retention, so a replay from Kafka is possible; the lake is the alternative and the only option for older ranges. Prefer the **lake with a batch run** when the fix does not depend on streaming semantics: it is cheaper, has no watermark concerns, and dedups globally.
3. **Isolate the backfill.** Run it as a separate job with its own consumer group or batch input, its own state, and its own transactional id prefix. It must never share dedup state or output transactions with the live job.
4. **Write with a new generation.** The backfill emits `(ad, window, totals, generation = 2, revision = 1)` for every window in the affected range, to the same topic or directly through the same guarded upsert. Because the guard compares `(generation, revision)`, each row is **replaced**, not added to, and a re-run of the backfill is harmless. The live job continues at generation 1 for new windows; for windows in the overlap period the backfill's generation wins. Bump the live job's generation at its next savepoint restart so later late re-firings for recent windows are not rejected.
5. **Dedup state at 10x replay speed** (if replaying through the stream job): the TTL is in processing time. At ten times real time, one wall-clock hour of TTL spans ten hours of event time, so the state holds ten times as many keys as in live operation (up to 10 billion at peak-hour rates). Either size the backfill cluster's state for that, shorten the TTL for the backfill (duplicates are close together in the log, so a few minutes of processing time is ample at replay speed), or throttle the replay. Also expect watermark quirks when reading old data from many partitions at different speeds; watermark alignment or a batch run avoids them.
6. **Capacity and isolation.** Replaying 15 billion events must not starve the live job or the brokers: use quotas on the backfill consumer and a separate compute pool.
7. **Derived data.** Re-run hourly and daily roll-ups for the range (they are recomputed totals, so this is an overwrite). The OLAP store receives the same higher-version rows.
8. **Pacing** is not backfilled; past days' pacing decisions cannot be changed. If the bug distorted today's spend, publish corrected running totals (the max-merge guard only accepts increases, so a downward correction needs an explicit reset message for the campaign-day).
9. **Money already invoiced.** Never edit an issued invoice. Compute the difference per campaign-hour between the old reconciled totals and the new ones and write `REPROCESS` adjustments with a deterministic id for this run. They appear as credits or debits on the next invoice (or a credit note), with the run id linking to the incident. Decide the policy for undercharges; many platforms do not bill customers retroactively for the platform's own error.
10. **Verify.** Reconcile the backfilled range against an independent batch computation before declaring it done, and keep the pre-backfill snapshot of the affected partitions until then.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Advertiser overbilled after a tracker timeout incident | Same click logged twice; "exactly-once" processing counted both inputs | Dedup by `click_id` in keyed, checkpointed state |
| Dedup pods thrash in GC, duplicates pass after a deploy | Dedup state in a heap map: long-lived, not partition-aligned, not durable | Keyed state in RocksDB with TTL, checkpointed with offsets |
| Multi-second pauses once a minute with a small live set | Window accumulators promoted then dying in the old generation | Off-heap state, or a concurrent collector, plus incremental primitive accumulators |
| State and checkpoints 100x larger than expected | Window function buffering every event | Incremental `AggregateFunction`; sketches for distinct counts |
| Aggregate table as large as the raw log | Unbounded dimension in the key | Dimension allow-list, normalisation, `OTHER` bucket; alert on compression ratio |
| All dashboards delayed during one viral ad | Hot key: one partition or subtask lags and holds the minimum watermark | Key the topic by `click_id`; salted two-stage aggregation |
| Counts doubled for hot ads only | Stage B summing re-fired partials | Replace per-salt value; emit totals |
| No windows fire while one partition is quiet | Watermark is the minimum across partitions | Idleness detection, with alerts on its side effect |
| Region's clicks missing after a network incident | Arrived beyond allowed lateness; dropped to late stream | Per-region aggregation; batch correction |
| Output topic silent while the job runs | Checkpoints not completing, so transactions never commit | Unaligned checkpoints; fix backpressure; alert on checkpoint age |
| Output records vanished after a long stall | Transaction exceeded `transaction.timeout.ms` and was aborted | Timeout above checkpoint plus recovery time; raise broker maximum |
| Row stuck at a stale total | Revision guard with an at-least-once sink after a restore | Transactional sink, or a monotone (maximum) guard |
| Sink at 1,000 rows/s | ORM `saveAll`: select plus write per row | One multi-row guarded upsert; collapse and sort the batch; commit database before offsets |
| Stream and batch agree but revenue is missing | Loss before the shared log | Independent counts from the edge; tracker counters |
| Backfill doubled the numbers | Corrections added to existing totals | New generation with a replacing guard; adjustments for issued invoices |
