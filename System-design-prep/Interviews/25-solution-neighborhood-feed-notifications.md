# 25 — Solution: Neighbourhood Feed and Digest Notifications (Nextdoor)

Staff-level reference guide for `25-problem-neighborhood-feed-notifications.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** The fan-out unit is the neighbourhood, not the member. A post is written once and indexed under each of the roughly 16 neighbourhoods that can see it, so a feed read is a single index range scan (or one Redis sorted-set read) keyed by the viewer's neighbourhood; geometry is evaluated only when a member joins or a boundary changes. The digest is a Spring Batch job whose identity is `(time zone, local date)`: a scheduler under a distributed lock merely *launches* that instance, the job repository refuses a second copy, and each chunk commits rows keyed by `(send_date, user_id)` so that a duplicate run, a restart, or an expired lock cannot produce a second email. Readers page by key in short transactions; nothing holds a snapshot for hours. Real-time notifications pass through a gate that deduplicates and rate-limits atomically per member, chooses channels by Strategy, and runs urgent, standard, and bulk traffic in separate lanes.

Topics owned elsewhere and only referenced here: outbox and rebalance mechanics (01), idempotency keys (02), retry topics and dead-letter handling (04), bulkheads and stampedes (06), queue tables with `SKIP LOCKED` (07, 17), persistence-context bloat (09), geo indexing in depth (37).

---

## 1. High-level design

```
                     Member apps / web
                            |
                     +------v-------+
                     | API Gateway  |
                     +--+--------+--+
            feed reads  |        |  posts, comments
                        v        v
               +-----------+  +--------------+     post.events (Kafka, key=post_id)
               |  Feed     |  |  Post        |-------------------------------+
               |  Service  |  |  Service     |  outbox + CDC (topic 01)      |
               +--+-----+--+  +------+-------+                               |
                  |     |            |                                       v
          ZSET per|     |hydrate     | one tx: post + post_audience   +--------------+
        viewing   v     v            v   (16 rows) + outbox           | Fan-out      |
        nbhd  +-------+ +-------------------------------+             | workers      |
              | Redis | | PostgreSQL (cell per region,  |             | (paged by    |
              +-------+ | hash shards by neighbourhood) |             | neighbourhood)|
                        | post, post_audience, member,  |             +------+-------+
                        | neighbourhood(_nearby)        |                    |
                        +---------------+---------------+      notify.urgent | notify.standard
                                        ^                                    v
        keyset pages, short transactions|                         +--------------------+
                                        |                         | Notification gate  |
   +-------------------+     +----------+----------+              | prefs, dedup, caps |
   | Digest launcher   |     | Batch workers       |              | (Redis Lua), channel|
   | @Scheduled +      |---->| Spring Batch job    |              | Strategy           |
   | ShedLock (15 min) |     | instance=(tz, date) |              +----+----------+----+
   +-------------------+     | partitioned, chunked|                   |          |
                             +----------+----------+            push.urgent   push.standard
                                        | chunk tx: digest_send rows        |          |
                                        v  (PK send_date, user_id)          v          v
                             +---------------------+               +-------------------+
                             | digest_send         |               | Push senders      |
                             | (daily partitions)  |               | APNs / FCM        |
                             +----------+----------+               +-------------------+
                                        | claim due rows, SKIP LOCKED, token bucket
                                        v
                             +---------------------+
                             | Digest senders      |---> Email provider
                             | hydrate + validate  |
                             +---------------------+
```

### Write flow (a post)

1. Post Service inserts the `post` row, about 16 `post_audience` rows (own neighbourhood plus the nearby set, read from `neighbourhood_nearby`), and an outbox row, in one transaction on the author's shard. Audience rows for neighbourhoods on another shard are written asynchronously from the event.
2. The event reaches `post.events`. A cache updater does `ZADD feed:{nbhd}` for each audience neighbourhood and trims to 500 entries.
3. Fan-out workers expand the event into per-member notification requests, one page of members at a time (K7), onto `notify.urgent` or `notify.standard`.
4. The gate applies preferences, dedup, and caps, selects channels, and forwards to channel topics. Senders call the push providers.

### Read flow (feed)

1. Look up the member's neighbourhood id (session or member cache).
2. `ZREVRANGEBYSCORE feed:{nbhd}` for 20 ids below the cursor; on a miss or deep page, query `post_audience` by keyset (K1).
3. Hydrate posts with a multi-get from the post cache, drop removed posts and muted authors, return with the next cursor.

### Digest flow

1. Every 15 minutes the launcher (one pod wins the lock) computes which `(tz, localDate)` slices are due — local time has reached 05:00, two hours before delivery — and launches each as a Spring Batch job instance.
2. The job reads subscribers by key in pages of 500, builds each digest draft (post ids only), and inserts `digest_send` rows with a jittered `release_at` between 06:45 and 07:45 local.
3. Digest senders claim due rows, hydrate and re-validate the posts, send under a token bucket, and mark the row.

---

## 2. Low-level design

### API contracts

```
GET /v1/feed?limit=20&cursor=<opaque(created_at, post_id)>
200: { "items": [ { "postId": ..., "neighbourhoodId": ..., "kind": "URGENT", ... } ],
       "nextCursor": "..." }

POST /v1/posts
Headers: Idempotency-Key: <uuid>
Body:    { "kind": "GENERAL|URGENT|FOR_SALE", "body": "...", "audience": "NEARBY|OWN_ONLY" }
201:     { "postId": 88120034, "createdAt": "..." }

PUT /v1/members/me/notification-preferences
Body:    { "digest": {"enabled": true, "localHour": 7},
           "push": {"replies": true, "newPosts": false, "urgent": true},
           "quietHours": {"from": "22:00", "to": "07:00"} }
```

Notification request on `notify.*` (key = `user_id`):

```json
{ "notificationId": "uuid", "userId": 123, "type": "NEW_POST|REPLY|URGENT_ALERT",
  "subjectId": "post:88120034", "priority": "URGENT|STANDARD",
  "dedupKey": "new_post:88120034", "expiresAt": "2026-11-30T12:10:00Z" }
```

### Schemas (PostgreSQL)

```sql
CREATE TABLE neighbourhood (
    neighbourhood_id BIGINT PRIMARY KEY,
    cell_id          SMALLINT    NOT NULL,                -- residency / region cell
    name             TEXT        NOT NULL,
    tz               VARCHAR(40) NOT NULL,                -- IANA zone id
    boundary         geography(MultiPolygon, 4326) NOT NULL,
    boundary_version INT         NOT NULL DEFAULT 1
);
CREATE INDEX ix_nbhd_boundary ON neighbourhood USING GIST (boundary);    -- point-in-polygon at signup only

CREATE TABLE neighbourhood_nearby (                       -- precomputed offline
    neighbourhood_id BIGINT NOT NULL,
    nearby_id        BIGINT NOT NULL,
    PRIMARY KEY (neighbourhood_id, nearby_id)
);

CREATE TABLE member (
    user_id          BIGINT PRIMARY KEY,
    neighbourhood_id BIGINT      NOT NULL,
    tz               VARCHAR(40) NOT NULL,
    digest_enabled   BOOLEAN     NOT NULL DEFAULT true,
    digest_bucket    SMALLINT    NOT NULL                 -- user_id % 16, fixed at insert
);
CREATE INDEX ix_member_digest ON member (tz, digest_bucket, user_id) WHERE digest_enabled;  -- batch keyset
CREATE INDEX ix_member_nbhd   ON member (neighbourhood_id, user_id);                        -- fan-out paging

CREATE TABLE post (
    post_id          BIGINT PRIMARY KEY,
    neighbourhood_id BIGINT      NOT NULL,
    author_id        BIGINT      NOT NULL,
    kind             VARCHAR(16) NOT NULL,
    status           VARCHAR(16) NOT NULL DEFAULT 'VISIBLE',
    body             TEXT        NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL
);

-- One row per (neighbourhood that can SEE the post, post). The feed index.
CREATE TABLE post_audience (
    viewer_nbhd_id   BIGINT      NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    post_id          BIGINT      NOT NULL,
    kind             VARCHAR(16) NOT NULL,
    PRIMARY KEY (viewer_nbhd_id, created_at, post_id)     -- scanned backwards for newest-first
);

-- Digest send requests: idempotency key, work queue, and audit in one table.
CREATE TABLE digest_send (
    send_date    DATE        NOT NULL,
    user_id      BIGINT      NOT NULL,
    tz           VARCHAR(40) NOT NULL,
    template_id  VARCHAR(32) NOT NULL,
    post_ids     JSONB       NOT NULL,                    -- references, not rendered HTML
    release_at   TIMESTAMPTZ NOT NULL,
    status       VARCHAR(12) NOT NULL DEFAULT 'PENDING',  -- PENDING, SENDING, SENT, SKIPPED, UNKNOWN, FAILED
    claimed_at   TIMESTAMPTZ,
    PRIMARY KEY (send_date, user_id)                      -- includes the partition key, so it is enforceable
) PARTITION BY RANGE (send_date);                         -- daily partitions, dropped after 7 days
CREATE INDEX ix_digest_due ON digest_send (release_at) WHERE status = 'PENDING';

CREATE TABLE notification_log (                           -- audit only; dedup gate is Redis
    user_id      BIGINT      NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    channel      VARCHAR(8)  NOT NULL,
    dedup_key    VARCHAR(64) NOT NULL,
    outcome      VARCHAR(12) NOT NULL                     -- SENT, DUPLICATE, SUPPRESSED, EXPIRED, FAILED
) PARTITION BY RANGE (created_at);                        -- daily partitions, dropped after 30 days
CREATE INDEX ix_notif_user ON notification_log (user_id, created_at DESC);

-- ShedLock's table (its documented shape)
CREATE TABLE shedlock (
    name       VARCHAR(64)  PRIMARY KEY,
    lock_until TIMESTAMP    NOT NULL,
    locked_at  TIMESTAMP    NOT NULL,
    locked_by  VARCHAR(255) NOT NULL
);
```

Redis keys: `feed:{nbhd}` (sorted set, score = created-at millis), `{u:<id>}:d:<channel>:<dedupKey>` (dedup, 48 h TTL), `{u:<id>}:cap:<localDate>` (daily counter). The `{u:<id>}` hash tag keeps a member's keys in one cluster slot so one Lua script can touch both.

### Key classes: Template Method and Strategy

```java
/** Template Method: the algorithm's order is fixed here; variants supply the hooks. */
public abstract class DigestBuilder {

    public final Optional<DigestDraft> build(MemberRow member, DigestWindow window) {
        List<PostRef> candidates = candidates(member, window);            // hook
        List<PostRef> visible    = removeHiddenFor(member, candidates);   // common: muted authors, own posts
        List<PostRef> fresh      = removeAlreadyPushed(member, visible);  // common: no repeat of a sent push
        List<PostRef> picked     = rank(member, fresh).stream().limit(maxItems()).toList();   // hook
        if (picked.size() < minItems()) return Optional.empty();          // nothing worth sending
        return Optional.of(new DigestDraft(member.userId(), templateId(), PostRef.ids(picked)));
    }

    protected abstract List<PostRef> candidates(MemberRow member, DigestWindow window);
    protected abstract String templateId();
    protected List<PostRef> rank(MemberRow member, List<PostRef> posts) { return posts; }  // default: given order
    protected int maxItems() { return 8; }
    protected int minItems() { return 3; }

    private List<PostRef> removeHiddenFor(MemberRow m, List<PostRef> posts) { /* ... */ return posts; }
    private List<PostRef> removeAlreadyPushed(MemberRow m, List<PostRef> posts) { /* ... */ return posts; }
}

final class DailyDigestBuilder extends DigestBuilder {
    private final NeighbourhoodCandidates candidatesByNbhd;     // shared per neighbourhood, see J7
    DailyDigestBuilder(NeighbourhoodCandidates c) { this.candidatesByNbhd = c; }
    @Override protected List<PostRef> candidates(MemberRow m, DigestWindow w) {
        return candidatesByNbhd.topFor(m.neighbourhoodId(), w);
    }
    @Override protected String templateId() { return "daily-digest-v3"; }
}

final class UrgentRecapBuilder extends DigestBuilder {
    private final NeighbourhoodCandidates candidatesByNbhd;
    UrgentRecapBuilder(NeighbourhoodCandidates c) { this.candidatesByNbhd = c; }
    @Override protected List<PostRef> candidates(MemberRow m, DigestWindow w) {
        return candidatesByNbhd.urgentFor(m.neighbourhoodId(), w);
    }
    @Override protected String templateId() { return "urgent-recap-v1"; }
    @Override protected int minItems() { return 1; }
}

/** Strategy: which channels carry this notification. Chosen by type; interchangeable; no shared skeleton. */
public interface ChannelStrategy {
    Set<NotificationType> handles();
    List<Channel> select(NotificationRequest n, MemberPrefs prefs, DeviceState devices);
}

@Component
final class UrgentAlertChannels implements ChannelStrategy {
    @Override public Set<NotificationType> handles() { return Set.of(NotificationType.URGENT_ALERT); }
    @Override public List<Channel> select(NotificationRequest n, MemberPrefs prefs, DeviceState devices) {
        if (!prefs.urgentEnabled()) return List.of();
        List<Channel> out = new ArrayList<>();
        if (devices.hasPushToken()) out.add(Channel.PUSH);                 // quiet hours do not apply
        if (!devices.hasPushToken() || !devices.activeWithinDays(30)) out.add(Channel.EMAIL);
        return out;
    }
}

@Component
final class SocialChannels implements ChannelStrategy {
    @Override public Set<NotificationType> handles() { return Set.of(NotificationType.REPLY, NotificationType.NEW_POST); }
    @Override public List<Channel> select(NotificationRequest n, MemberPrefs prefs, DeviceState devices) {
        if (!prefs.allows(n.type()) || prefs.inQuietHours(n.createdAt())) return List.of();
        return devices.hasPushToken() ? List.of(Channel.PUSH) : List.of();   // no push: left for the digest
    }
}

@Component
public class ChannelSelector {
    private final Map<NotificationType, ChannelStrategy> byType = new EnumMap<>(NotificationType.class);
    public ChannelSelector(List<ChannelStrategy> strategies) {
        strategies.forEach(s -> s.handles().forEach(t -> byType.put(t, s)));
        for (NotificationType t : NotificationType.values())
            if (!byType.containsKey(t)) throw new IllegalStateException("No ChannelStrategy for " + t);
    }
    public List<Channel> select(NotificationRequest n, MemberPrefs p, DeviceState d) {
        return byType.get(n.type()).select(n, p, d);
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Feed model | Pull, indexed by viewing neighbourhood (`post_audience`) plus a Redis sorted set per neighbourhood | 340,000 timelines instead of 100 million; one range scan per read | **Per-member fan-out on write**: 5M posts x up to 5,000 viewers of writes for content most members never open. **Pure query-time merge over 16 neighbourhoods**: the slow plans in K1 |
| Geography | PostGIS polygons, evaluated at signup and boundary change; precomputed nearby table | Exact membership with no geometry on the read path | **Radius query per feed read**: CPU-heavy and unnecessary when membership is static. **Geohash prefix only**: neighbourhood boundaries are irregular polygons, not cells |
| Post store | PostgreSQL; region cells for residency, hash shards by neighbourhood within a cell | Transactional post plus audience rows; spreads a hot metro across shards | **Shard by metro**: a regional emergency becomes one hot shard (A4). **Cassandra**: a fine fit for `post_audience`, weaker for the transactional write and moderation updates |
| Batch framework | Spring Batch, partitioned chunk step | Chunk transactions, restart metadata, skip handling, job-instance identity for free | **Hand-rolled loop**: everyone reinvents restart and gets it wrong. **Spark/Flink job**: sensible if digests needed heavy joins; here the work is a keyed scan plus lookups |
| Single-run guard | ShedLock on the launcher **and** job-instance identity **and** `digest_send` primary key | Each layer covers the failure of the one above | **Lock only**: expiry and pauses break it (J2). **Kubernetes CronJob only**: can double-start or miss; fine as a trigger, not as a guarantee. **Quartz cluster**: works, heavier, clock-sensitive |
| Digest dispatch | `digest_send` as a queue table, claimed with `SKIP LOCKED` | Delayed release (`release_at`), per-row status, restart-safe, no second system | **Kafka for digests**: no native delay; 15M messages sitting two hours in a topic with consumers that must not consume yet. Kafka stays on the real-time path |
| Real-time transport | Kafka, key = `user_id`, separate topics per priority | Per-member serial processing; lanes; replay | **One topic with a priority field**: urgent messages queue behind bulk in the same partitions |
| Dedup and caps | Redis, atomic Lua per member; Postgres log for audit | 20,000 checks/s at sub-millisecond cost | **Unique index in Postgres for every push**: 300M inserts/day on the hot path for a guarantee that pushes do not need. Used only for the digest, where it matters |
| Scheduler | `@Scheduled` in the batch deployment only | Keeps batch CPU, memory, and connections away from API pods | Scheduling inside the 40 API pods (J1) |

---

## 4. Production code and configuration

### 4.1 Launcher: locked, short, and safe to run twice

```java
@Configuration
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "PT5M")
class SchedulingConfig {
    @Bean
    LockProvider lockProvider(DataSource dataSource) {
        return new JdbcTemplateLockProvider(
            JdbcTemplateLockProvider.Configuration.builder()
                .withJdbcTemplate(new JdbcTemplate(dataSource))
                .usingDbTime()                       // compare against the database clock, not each pod's
                .build());
    }

    /** Launch returns immediately; the job runs on its own executor, not on the scheduler thread. */
    @Bean
    JobLauncher asyncJobLauncher(JobRepository jobRepository) throws Exception {
        TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();   // Spring Batch 5 name
        launcher.setJobRepository(jobRepository);
        launcher.setTaskExecutor(new SimpleAsyncTaskExecutor("digest-job-"));
        launcher.afterPropertiesSet();
        return launcher;
    }
}

@Component
class DigestLauncher {
    private final JobLauncher asyncJobLauncher;
    private final Job dailyDigestJob;
    private final DigestSliceCalculator slices;      // which (tz, localDate) have reached the build hour
    private final Clock clock;

    @Scheduled(cron = "0 */15 * * * *", zone = "UTC")
    @SchedulerLock(name = "digest-launcher", lockAtMostFor = "PT5M", lockAtLeastFor = "PT1M")
    public void launchDueSlices() {
        LockAssert.assertLocked();                   // fails loudly if the proxy was bypassed
        for (DigestSlice slice : slices.dueAt(clock.instant())) {
            JobParameters params = new JobParametersBuilder()
                    .addString("tz", slice.tz())                          // identifying
                    .addString("sendDate", slice.localDate().toString())  // identifying
                    .toJobParameters();
            try {
                asyncJobLauncher.run(dailyDigestJob, params);
            } catch (JobInstanceAlreadyCompleteException | JobExecutionAlreadyRunningException e) {
                // Expected whenever a slice is due for more than one tick, or two launchers overlap.
            } catch (JobRestartException | JobParametersInvalidException e) {
                throw new IllegalStateException("Cannot launch " + slice, e);
            }
        }
    }
}
```

`dueAt` returns every slice whose local time is past the build hour and within a four-hour catch-up window. It does not test for equality with the hour, so a missed tick, a daylight-saving jump, or a launcher outage is caught on the next run, and the job-instance identity stops the repeat.

### 4.2 The digest job: partitioned, chunked, keyset-read, idempotent write

```java
@Configuration
class DailyDigestJobConfig {

    @Bean
    Job dailyDigestJob(JobRepository repo, Step candidatesStep, Step digestMasterStep) {
        return new JobBuilder("dailyDigest", repo)
                .start(candidatesStep)          // per-neighbourhood top posts, computed once (J7)
                .next(digestMasterStep)
                .build();
    }

    @Bean
    Step digestMasterStep(JobRepository repo, Step digestWorkerStep, TaskExecutor batchExecutor) {
        return new StepBuilder("digestMaster", repo)
                .partitioner("digestWorker", gridSize -> {
                    Map<String, ExecutionContext> parts = new HashMap<>();
                    for (int bucket = 0; bucket < 16; bucket++) {            // member.digest_bucket
                        ExecutionContext ctx = new ExecutionContext();
                        ctx.putInt("bucket", bucket);
                        parts.put("bucket-" + bucket, ctx);
                    }
                    return parts;
                })
                .step(digestWorkerStep)
                .taskExecutor(batchExecutor)                                // 16 threads
                .build();
    }

    @Bean
    Step digestWorkerStep(JobRepository repo, PlatformTransactionManager txManager,
                          JdbcPagingItemReader<MemberRow> memberReader,
                          ItemProcessor<MemberRow, DigestSendRow> digestProcessor,
                          JdbcBatchItemWriter<DigestSendRow> digestWriter,
                          SkipListener<MemberRow, DigestSendRow> skipRecorder) {
        return new StepBuilder("digestWorker", repo)
                .<MemberRow, DigestSendRow>chunk(500, txManager)            // one transaction per 500 members
                .reader(memberReader)
                .processor(digestProcessor)
                .writer(digestWriter)
                .faultTolerant()
                .skip(DigestBuildException.class)                           // one bad member must not stop a slice
                .skipLimit(1000)                                            // a systemic bug still fails the step
                .listener(skipRecorder)
                .build();
    }

    /** One reader per partition (step scope). Pages by key: WHERE user_id > last ORDER BY user_id LIMIT 500. */
    @Bean
    @StepScope
    JdbcPagingItemReader<MemberRow> memberReader(
            DataSource dataSource,
            @Value("#{jobParameters['tz']}") String tz,
            @Value("#{stepExecutionContext['bucket']}") Integer bucket) {
        return new JdbcPagingItemReaderBuilder<MemberRow>()
                .name("memberReader")                                       // key for restart state
                .dataSource(dataSource)
                .selectClause("SELECT user_id, neighbourhood_id, tz")
                .fromClause("FROM member")
                .whereClause("WHERE tz = :tz AND digest_bucket = :bucket AND digest_enabled")  // stable predicate
                .sortKeys(Map.of("user_id", Order.ASCENDING))               // unique, immutable
                .parameterValues(Map.of("tz", tz, "bucket", bucket))
                .pageSize(500)
                .rowMapper(new DataClassRowMapper<>(MemberRow.class))
                .build();
    }

    @Bean
    @StepScope
    ItemProcessor<MemberRow, DigestSendRow> digestProcessor(
            DigestBuilder dailyDigestBuilder, ReleaseSchedule schedule,
            @Value("#{jobParameters['sendDate']}") String sendDate) {
        LocalDate date = LocalDate.parse(sendDate);
        return member -> dailyDigestBuilder.build(member, DigestWindow.endingOn(date, member.tz()))
                .map(draft -> DigestSendRow.of(date, member, draft, schedule.releaseAt(member, date)))
                .orElse(null);                                              // null = filtered, nothing written
    }

    @Bean
    JdbcBatchItemWriter<DigestSendRow> digestWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<DigestSendRow>()
                .dataSource(dataSource)
                .sql("""
                    INSERT INTO digest_send (send_date, user_id, tz, template_id, post_ids, release_at)
                    VALUES (:sendDate, :userId, :tz, :templateId, CAST(:postIdsJson AS jsonb), :releaseAt)
                    ON CONFLICT (send_date, user_id) DO NOTHING
                    """)
                .beanMapped()
                .assertUpdates(false)        // a conflict updates 0 rows; that is success, not an error
                .build();
    }
}
```

The processor has no side effects and the writer is idempotent, so the chunk can be re-run, scanned item by item after a failure, or executed by an accidental second job without any member-visible effect.

### 4.3 Digest sender: claim, validate at send time, rate-limit

```java
@Component
class DigestSender {
    private static final String CLAIM = """
        WITH due AS (
            SELECT send_date, user_id FROM digest_send
             WHERE status = 'PENDING' AND release_at <= now()
             ORDER BY release_at
             LIMIT :batch
             FOR UPDATE SKIP LOCKED)
        UPDATE digest_send d
           SET status = 'SENDING', claimed_at = now()
          FROM due
         WHERE d.send_date = due.send_date AND d.user_id = due.user_id
        RETURNING d.send_date, d.user_id, d.template_id, d.post_ids
        """;

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final PostHydrator posts;            // current state: removed posts and deleted authors drop out
    private final EmailClient email;             // timeouts set; no DB connection held while calling
    private final RateLimiter providerBudget;    // Resilience4j; this pod's share of the provider quota

    /** Runs continuously on a small pool of sender threads. */
    void drainOnce() {
        List<ClaimedDigest> batch = tx.execute(s ->
                jdbc.sql(CLAIM).param("batch", 200).query(ClaimedDigest.class).list());   // short transaction
        for (ClaimedDigest d : batch) {
            String outcome;
            try {
                List<Post> live = posts.visibleTo(d.userId(), d.postIds());
                if (live.size() < 3) {
                    outcome = "SKIPPED";                                   // content went stale; send nothing
                } else {
                    providerBudget.acquirePermission();                    // blocks up to its timeout
                    email.send(DigestEmail.render(d, live));
                    outcome = "SENT";
                }
            } catch (PermanentEmailException e) {                          // hard bounce, suppressed address
                outcome = "FAILED";
            } catch (Exception e) {                                        // timeout: provider may have accepted it
                outcome = "UNKNOWN";                                       // not re-sent; see K8
            }
            jdbc.sql("UPDATE digest_send SET status = :s WHERE send_date = :d AND user_id = :u AND status = 'SENDING'")
                .param("s", outcome).param("d", d.sendDate()).param("u", d.userId()).update();
        }
    }
}
```

A sweeper marks rows left in `SENDING` for more than 15 minutes (a crashed sender) as `UNKNOWN` and counts them.

### 4.4 Notification gate: dedup and daily cap in one atomic step

```lua
-- KEYS[1] = {u:<id>}:d:<channel>:<dedupKey>     KEYS[2] = {u:<id>}:cap:<localDate>
-- ARGV[1] = dedup TTL seconds   ARGV[2] = daily cap   ARGV[3] = counter TTL seconds   ARGV[4] = '1' if exempt from cap
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) == false then
    return 0                                   -- DUPLICATE
end
if ARGV[4] == '1' then
    return 1                                   -- ADMIT, not counted
end
local n = redis.call('INCR', KEYS[2])
if n == 1 then redis.call('EXPIRE', KEYS[2], ARGV[3]) end
if n > tonumber(ARGV[2]) then
    return 2                                   -- OVER_CAP: leave for the digest
end
return 1                                       -- ADMIT
```

```java
@Component
class NotificationGateListener {
    private final ChannelSelector channels;
    private final MemberContext members;               // cached prefs + device state
    private final NotificationGate gate;                // runs the script above
    private final KafkaTemplate<String, ChannelMessage> out;
    private final SuppressedRecorder suppressed;

    @KafkaListener(topics = "notify.standard", groupId = "notification-gate-standard", concurrency = "8")
    public void onRequest(NotificationRequest n) {
        if (n.expiresAt().isBefore(Instant.now())) return;                     // stale: drop, do not send late
        MemberPrefs prefs = members.prefs(n.userId());
        for (Channel channel : channels.select(n, prefs, members.devices(n.userId()))) {
            switch (gate.admit(n, channel, prefs)) {
                case ADMIT     -> out.send(channel.topicFor(n.priority()), String.valueOf(n.userId()),
                                           ChannelMessage.of(n, channel));
                case DUPLICATE -> { /* metric only */ }
                case OVER_CAP  -> suppressed.record(n, channel);               // digest may still include it
            }
        }
    }
}
```

Urgent alerts use a separate listener, group, and deployment on `notify.urgent`, and a different order of operations (K4).

### 4.5 Configuration

```yaml
spring:
  batch:
    job:
      enabled: false                 # do NOT run every Job bean at application startup
    jdbc:
      initialize-schema: never       # metadata tables are created by migrations
  task:
    scheduling:
      pool:
        size: 4                      # default is 1: one slow @Scheduled method delays all the others
  datasource:
    hikari:
      maximum-pool-size: 24          # 16 partition threads + launcher, sweeper, listeners (J7)
      connection-timeout: 2000
      data-source-properties:
        options: "-c statement_timeout=15000 -c idle_in_transaction_session_timeout=30000"
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 200
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 60000
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Feed model

Visibility is defined by geography: everyone in a neighbourhood sees the same candidate set. So the natural fan-out unit is the **neighbourhood**, and there are 340,000 of them, against 100 million members.

- **Per-member fan-out on write** would turn 5M posts/day into up to 5M x 5,000 timeline inserts in the worst case, most of them for members who are not active that day.
- **Neighbourhood fan-out on write**: each post is indexed under about 16 viewing neighbourhoods: 5M x 16 = 80M small rows/day (about 900/s average), and 16 `ZADD`s.
- **Read**: one sorted-set range for the member's own neighbourhood key, then hydrate and apply per-member filters (muted authors, blocked members). Personalisation is a cheap filter on a shared list.

Cache size: 340,000 keys x 500 entries x about 70 bytes per sorted-set entry is about 12 GB — one modest Redis cluster. A follow-graph product at the same scale would need tens of millions of per-user timelines.

If ranking replaces strict recency, the shared list becomes the candidate set and ranking runs over 100–500 candidates per request; the storage design does not change.

#### A2. Geography

- **Membership**: at signup or address change, geocode the address to a point and run one point-in-polygon query (`ST_Covers(boundary, point)` using the GiST index). Store `neighbourhood_id` on the member. That is tens of thousands of queries a day, not thousands a second.
- **Nearby**: computed offline (`ST_DWithin` between boundaries, capped to the closest 15 or so), stored in `neighbourhood_nearby`, and versioned.
- **Read path**: no geometry at all. The feed, fan-out, and digest all work from integer ids.

**Boundary redraw or split** is the hard part and is itself a batch job:
1. Create the new neighbourhood rows and nearby sets with a new `boundary_version`; nothing reads them yet.
2. Reassign members in chunks (the same chunked, restartable pattern as the digest; J3).
3. Backfill `post_audience` for the new neighbourhoods from the recent posts of the neighbourhoods they now see (30 days is enough; older history can be filled lazily).
4. Rebuild the Redis keys for affected neighbourhoods, then flip the version.
5. Until the flip, members see the old view. A digest slice that runs mid-migration reads whichever assignment each member has at that moment; because the digest key is the member, nobody gets two.

For "posts within 2 km of me" style features, a cell index (geohash or S2) is the right tool; see topic 37.

#### A3. Partitioning the post store

| Scheme | Single-shard | Cross-shard | Weakness |
|---|---|---|---|
| By metro region | Feed read, post write including audience rows, digest candidates | Only neighbourhoods at a region edge | A regional emergency is one hot shard; region sizes are very unequal |
| Hash by neighbourhood id | Feed read (keyed by the *viewing* neighbourhood); member lookups | Writing audience rows for nearby neighbourhoods on other shards | Every post write touches several shards unless done asynchronously |

Choice: **two levels**. A top-level cell per jurisdiction (data residency, latency), and within a cell, hash logical shards by neighbourhood id. `post_audience` and the member table are keyed by the viewing neighbourhood, so every read is single-shard. On write, the post and its own-neighbourhood audience row commit locally; audience rows for nearby neighbourhoods on other shards are applied by a consumer of the post event, idempotently (the primary key makes re-application a no-op). Nearby neighbourhoods see the post a second or so later, which nobody can observe.

What you give up: a cross-shard transaction you did not need. What you must handle: a post removed by moderation must disappear everywhere — filter by post status at hydration time rather than trying to delete 16 rows atomically, and clean the audience rows asynchronously.

#### A4. Hot region

- **Feed store**: with hash sharding, 2,000 neighbourhoods spread across all shards in the cell; writes rise from about 58/s to a few hundred per second in total — nothing. With metro sharding it would all land on one primary.
- **Cache**: reads concentrate on 2,000 keys, each still served by one range read. Risk is a stampede if those keys are evicted or rebuilt at once (topic 06), so rebuilds are per key with request coalescing.
- **Hydration**: the same few hundred urgent posts are fetched by everyone; the post cache absorbs it.
- **Notification pipeline**: this is where it hurts. 50x urgent posts, each fanning out to up to 5,000 members: if 2,000 neighbourhoods produce 20 urgent posts an hour each, that is 40,000 posts x roughly 5,000 recipients = 200 million pushes an hour, about 55,000/s, nearly three times the global peak. The urgent lane is exempt from the daily cap by design.
- **First complaint**: not slowness. It is "my phone has buzzed sixty times in an hour". Then, once the lane backs up, "the evacuation alert arrived twelve minutes late".

Response: bundling and collapse for crisis volume (K7), urgent-lane autoscaling on lag measured in seconds, official-agency alerts in their own lane that nothing else can occupy, and feed reads degraded to cache-only if the database is under pressure.

#### A5. Single points of failure on the digest path

| Component | Failure effect | Mitigation |
|---|---|---|
| Launcher (scheduled method) | No slice launched: no digest | Runs on several batch pods under a lock; `dueAt` uses a catch-up window, so the next tick launches the missed slice; alert "slice due but no job instance" |
| Lock table / its database | Nobody can acquire: no launch. Or lock expires mid-run: two launchers | Catch-up window for the first; job-instance identity makes the second harmless |
| Job repository database | Jobs cannot start or record progress | Same HA as the main database; it is small. Without it Spring Batch cannot run, so treat it as tier-1 during send windows |
| Batch worker pod | Slice stalls with status `STARTED` | Stale-execution reconciler and restart (J4); partitions resume from their last committed chunk |
| Member / post database | Build fails or slows | Keyset reads against a replica with bounded staleness (K2); step retries; late digest rather than none |
| `digest_send` table | No queue | It is in the primary store; daily partitions keep it small |
| Digest sender pods | Rows sit in `PENDING`: late digest | Several pods, `SKIP LOCKED` claims; rows left in `SENDING` are swept |
| Email provider | Throttling or outage: late, or unknown outcomes | Token bucket, adaptive backoff, optional secondary provider for failover; `UNKNOWN` rows counted rather than blindly re-sent |
| Clock / time-zone data | Wrong send hour, particularly around daylight-saving changes | IANA zone ids, never fixed offsets; database time for the lock; slices keyed by local date |

#### A6. Delivery guarantees by class

| Class | Cost of a miss | Cost of a duplicate | Choice |
|---|---|---|---|
| Urgent safety alert | Potentially serious | Mild annoyance, and it collapses on the device | **At-least-once.** Send, then record; use provider collapse identifiers so a duplicate replaces rather than repeats |
| "Someone replied" push | Trivial: visible in the app and eligible for the digest | Annoying, erodes trust, drives opt-outs | **At-most-once.** Reserve the dedup key first; if the process dies before sending, the push is lost and that is acceptable |
| Daily digest email | Small: tomorrow's digest covers it | Looks like spam; complaints damage sender reputation for everyone | **At-most-once at the provider boundary**, with strong exactly-once effort before it (unique key per member per day). An unknown outcome is not re-sent |

Saying "exactly once" for all three is the wrong answer; the right one names which side each class errs on and why.

#### A7. [Staff] Send-time shaping

Consequences of "all 15 million at exactly 07:00":

- **Provider limits.** At 5,000 messages/s, 15 million takes 50 minutes regardless of intent. Exactly 07:00 is not physically available.
- **Receiving-side throttling and reputation.** Mailbox providers defer or junk sudden bursts from a sending IP pool. A steady, predictable daily rate per IP is what builds reputation; a spike every morning is what destroys it.
- **Click-through wave.** If 5% of recipients open within ten minutes of a simultaneous send, that is 750,000 sessions in 600 s = 1,250 sessions/s; at about five requests each, 6,250 extra requests/s on a feed whose normal peak is 8,000/s. Spread across an hour, the same opens add roughly 1,000 requests/s. The digest is a self-inflicted thundering herd unless shaped (topics 06 and 19 cover the admission side).
- **Staleness.** A digest built at 05:00 can reference posts removed by 07:00. The earlier you build, the more you must re-validate at send.
- **Cold caches.** The neighbourhoods being clicked into are exactly those in the slice; warm their feed keys as part of the job.

What to commit to: "95% delivered between 06:45 and 07:45 local, at a stable time for each member". The release offset is a hash of the member id, so a member's digest arrives at the same minute every day and the load is flat. Build starts two hours early so that a failed run has time to restart. Content is stored as references and validated at send. Members who usually open early can be placed early in the window — a ranking of the release schedule, not a change of architecture.

### Java, Spring Boot, and concurrency

#### J1. Scheduled job on every pod

`@Scheduled` is a per-JVM timer. Forty pods means forty independent schedulers; at the top of the hour each one loads the same subscribers and sends. Nothing in the code records that a member has been handled, so each member gets up to forty emails (fewer only by luck, if pods crash or overlap with a late state update).

Ways to get a single execution:

| Approach | Weakness |
|---|---|
| **Distributed lock** (ShedLock over the database or Redis) | The lock has an expiry. If the work outlives it, or the holder pauses, a second pod runs concurrently (J2). It also only *skips*; it does not queue or retry |
| **One scheduler by construction**: a dedicated single-replica deployment, leader election, or a Kubernetes CronJob with `concurrencyPolicy: Forbid` | A singleton is briefly absent during rescheduling (missed tick). CronJobs are documented as able, in rare cases, to start a job twice or not at all, and the documentation's advice is that jobs be idempotent |
| **Clustered scheduler** (Quartz with a JDBC job store) | Heavier; relies on database row locks and reasonably synchronised clocks; misfire policies need thought |

Why a lock is not sufficient for "exactly one digest per member": a lock controls *who starts*. It says nothing about work already half-done by a previous holder, a restart after a crash, a manual re-run by an operator, or a second holder after expiry. The guarantee has to live with the data:

1. **Job-instance identity**: the job for `(tz, sendDate)` can exist once; the job repository's unique constraint refuses a second.
2. **Per-member key**: `digest_send (send_date, user_id)`; a second insert is a no-op.
3. **Claim before send**: a row is sent only by the worker that moved it from `PENDING` to `SENDING`.

With those in place the lock is an optimisation that avoids wasted work, and it is fine for it to be imperfect.

Also move the scheduler out of the API pods entirely: batch CPU, heap, and connections should not compete with request serving.

#### J2. Lock tuning

**Timeline.** Cron fires every 15 minutes. At 07:00 pod A takes the lock with `lock_until = 07:05` and starts a 50-minute synchronous run. ShedLock releases the lock when the method returns, but `lockAtMostFor` is the point at which the lock is considered abandoned. At 07:15 the lock expired ten minutes ago: pod B acquires it and starts the same slice. Likewise at 07:30 and 07:45. Four concurrent runs over the same members; members not yet marked by an earlier run get up to four emails.

**The two settings.**
- `lockAtMostFor`: the safety expiry in case the holder dies without releasing. It must be comfortably longer than the longest normal execution — which is impossible to promise for a job whose duration grows with the user base. That is the argument for keeping the locked method tiny.
- `lockAtLeastFor`: the minimum time the lock is held even if the method finishes in milliseconds. It stops another pod, whose timer fires a moment later or whose clock is slightly behind, from running the same tick again.

**Clocks.** By default the provider compares `lock_until` with the application node's clock, so skew between pods can make a lock look expired early. `usingDbTime()` makes the database the single clock.

**The stalled holder.** A pod pauses for six minutes while holding a five-minute lock. The lock expires, another pod acquires it and starts working, and then the first pod resumes with no idea that anything changed. Two holders are now active. This is a property of every lease-based lock: mutual exclusion cannot be guaranteed by the lock service alone. It requires the *protected resource* to reject the stale holder, by a fencing token or, as here, by unique keys that make the second writer's work a no-op. Extending the lock from inside the job (ShedLock offers a lock extender) narrows the window; it does not close it.

**Redesign** (section 4.1): the scheduled method only launches job instances and returns in milliseconds, so `lockAtMostFor = 5 minutes` is honest. The job runs asynchronously. Two pods running the launcher at once is harmless: the second gets `JobExecutionAlreadyRunningException` or `JobInstanceAlreadyCompleteException`.

#### J3. One giant transaction

What is wrong:

- **Memory.** 15 million managed entities, each with a snapshot copy for dirty checking: tens of gigabytes. The pod is OOM-killed long before the loop ends (persistence-context growth is covered in topic 09).
- **Transaction duration.** One transaction for hours. It pins a connection, holds row locks on every updated member until commit (a member editing their profile blocks), and holds back the vacuum horizon for the whole database (K2).
- **Remote call inside the transaction.** 15 million HTTP calls while holding a connection and locks (topic 01, J1).
- **Failure behaviour.** An exception at member 14,999,999 rolls back every `lastDigestDate` update, but 14,999,998 emails have left. The re-run sends them all again. There is no record of progress and no way to resume.
- **Flush cost.** Each auto-flush dirty-checks every managed entity, so the loop degrades quadratically.

**Chunk-oriented redesign.** Read, process, and write in chunks; each chunk is one transaction. In Spring Batch the chunk transaction wraps reading, processing, and writing for that chunk, and the step's progress (the execution context) is saved in the same commit.

- Inside the transaction: the page read, pure in-memory digest assembly, the batched insert of `digest_send` rows, and the progress update.
- Outside: anything remote or slow. The email call moves to the sender (section 4.3), downstream of a committed row. The processor produces references, not rendered emails.

**Chunk size.**

| Size | Effect |
|---|---|
| 50 | 300,000 commits for the slice. Each commit also writes step metadata, so commit and bookkeeping overhead dominates; throughput drops |
| 500 | 30,000 commits. Transactions of a few hundred milliseconds, at most 500 members redone after a failure, a JDBC batch that fits in one or two network round trips. A reasonable default; confirm by measuring |
| 50,000 | Few commits, but each transaction runs for minutes, holds 50,000 inputs and outputs in memory, redoes 50,000 on any failure, and a single bad item triggers item-by-item re-processing of all 50,000 (J4) |

Rule: the chunk is your unit of redo and your transaction length. Choose the largest size whose transaction time you would accept for an online write, then stop.

#### J4. Restart after a crash

**What Spring Batch knows.** The job repository holds the job execution and one step execution per partition, each with a commit count and an execution context written at the last committed chunk (for the paging reader, how far it had read). Partitions that finished are `COMPLETED`.

**What it does not know.** That the JVM died. The execution and the in-flight step executions still say `STARTED` with no end time. Spring Batch has no heartbeat.

**Why the restart is refused.** Launching the same parameters finds a running execution for that job instance and throws `JobExecutionAlreadyRunningException`. Recovery: a reconciler (run at worker startup and periodically) finds executions in `STARTED` whose owning pod no longer exists — record the pod name in the execution context — sets their status and the status of their unfinished step executions to `FAILED` with an end time, and relaunches. The job operator API has operations for stopping and abandoning executions; the exact calls differ between versions, so check yours. On restart, completed partitions are not re-run; failed ones resume from their saved position.

**Who is at risk.** In this design, nobody:
- The chunk in flight when the pod died had not committed: no `digest_send` rows, no progress update. It is re-read and re-written.
- If the job repository shares the data source and transaction manager with the business tables (it does here), progress and rows commit atomically. If it does not, a chunk can commit rows and lose its progress update; the re-run hits `ON CONFLICT DO NOTHING`.
- Nothing was *sent* inside the chunk, so re-processing has no external effect.

In the naive design (send inside the loop) the members in the uncommitted portion get a second email on restart, and that is the whole reason for separating "decide to send" from "send".

**Skip and scan.** In a fault-tolerant step, when the writer throws for a chunk, Spring Batch rolls the chunk back and then re-processes its items one at a time, each in its own transaction, to find the item that fails. That item is skipped (and counted against `skipLimit`); the rest commit. Consequences:
- The **processor runs again** for items it already processed. It must be free of side effects, or declared non-transactional so its cached output is reused.
- The skip listener should persist the skipped member and reason to a table for a repair pass.
- `skipLimit` turns a systemic bug (every item failing) into a failed step quickly, instead of a "successful" job that skipped 15 million members.

#### J5. The paging reader that skips rows

`JpaPagingItemReader` pages by **offset**: page *n* is `OFFSET n * 500 LIMIT 500`. The predicate includes `lastDigestDate < :today`, and the writer changes exactly that column.

- Page 0 reads rows 1–500 of the matching set. The chunk commits; those 500 no longer match.
- Page 1 asks for `OFFSET 500`. But the matching set has shifted up by 500: the rows that were 501–1,000 are now 1–500 and are **skipped**; the reader gets what used to be 1,001–1,500.
- Every other page of members is skipped. The reader eventually returns null, the job completes "successfully", and half the slice has no digest.

Fixes:
1. **Page by key over a stable predicate.** Read `WHERE tz = :tz AND digest_enabled AND user_id > :lastId ORDER BY user_id LIMIT 500`, and move the "already done today" test out of the reader into the idempotent write (`digest_send` primary key). `JdbcPagingItemReader` works this way: its query provider continues from the last sort-key value rather than using an offset, which is why the sort key must be unique (and should be immutable).
2. **Do not mutate what you page over.** Record completion in a separate table, as above, so the paged set never changes underneath the reader.

A hack that appears in older code — always reading page 0 because processed rows fall out of the set — gives correct coverage but breaks if any item is skipped (the same rows return forever) and defeats restart bookkeeping.

**Cost of offset paging.** The database must produce and discard every row before the offset. Page *k* costs `k x 500` row visits; over 30,000 pages the total is about 30,000² / 2 x 500 = 225 billion row visits for 15 million rows. Keyset paging costs one index descent per page.

#### J6. Pattern selection

**Template Method for digest variants** (section 2). `DigestBuilder.build` is `final` and fixes the order: get candidates, remove hidden, remove already-pushed, rank, cut, apply the minimum. Subclasses override only the hooks: where candidates come from, which template, how many items. The invariant steps — a muted author never appears, a post already pushed is not repeated — cannot be forgotten by a new variant because they are not overridable. Spring Batch itself has the same shape: the framework owns the read-process-write-commit loop and you supply the reader, processor, and writer.

**Strategy for channel selection** (section 2). Each notification type maps to a `ChannelStrategy` that decides the channels from preferences and device state. The selector builds the map at startup and fails if a type has no strategy. Adding SMS for urgent alerts in one country is a new strategy or a change inside one, with no edits to an `if/else` shared by every type.

**The difference.** Template Method varies *steps inside a fixed algorithm* through inheritance, decided at compile time. Strategy swaps *the whole algorithm* through composition, decided at run time.

**When Template Method becomes a liability.**
- Variants need different step *orders*, or to drop a step: you start adding boolean hooks (`shouldRank()`, `skipDedup()`), which is the base class turning back into the `if/else` you removed.
- Two axes of variation (digest type x country rules) multiply subclasses.
- The base class accumulates dependencies only some variants need, and tests must subclass to exercise anything.

Then move to composition: a `DigestBuilder` assembled from a `CandidateSource`, a list of `Filter`s, and a `Ranker` — strategies and a small pipeline — configured per variant. Keep the fixed skeleton only for what is truly invariant.

#### J7. [Staff] Sizing the batch

**Throughput needed.** 15,000,000 / 7,200 s = about 2,100 members/s to finish within the lead window; aim for half the window so a failed run can restart: about 4,200/s.

**Per thread.** A chunk of 500 at 3 ms each is 1.5 s of processing, plus roughly 80 ms for the page read and the batched write: about 315 members/s per thread. For 4,200/s that is 14 threads; use **16 partitions**, which also divides cleanly by `digest_bucket`. CPU: 4,200/s x 3 ms = 12.6 cores busy, so two or three worker pods, or remote partitioning if one JVM is not enough.

**Why a shared reader fails.** `JdbcPagingItemReader` keeps state between calls: the current page, the position within it, the last sort-key value. Sixteen threads calling `read()` interleave updates to that state, so pages are fetched twice or skipped. Correct options:
1. **Partitioning** (chosen): each partition gets its own step-scoped reader over a disjoint key range (`digest_bucket = n`), its own execution context, and independent restart.
2. **A synchronised reader** (`SynchronizedItemStreamReader` around the delegate) in a multi-threaded step. Reads are serialised and processing is parallel. It works, but chunk completion order is no longer deterministic, so saved reader state is not a trustworthy restart point; such steps normally disable state saving and rely on idempotent writes alone.

Partition by a stored bucket column rather than by `user_id` ranges: id ranges are uneven for a given time zone, and a predicate such as `user_id % 16 = n` cannot use the index.

**Connections.** With the reader, writer, and job repository all on one data source and one transaction manager, each partition thread uses one connection for the duration of its chunk. Sixteen threads need 16, plus the launcher, sweeper, and listeners: a pool of 24. If the job repository is on a separate data source, or a cursor reader holds its own connection, a thread needs two at once and the sizing rule from topic 01 (J3) applies. Batch pools are separate from the API pods' pools, and the total is budgeted against the database's connection limit.

**The order-of-magnitude optimisation.** Every member of a neighbourhood has the same candidate set. Compute "top 30 posts visible to neighbourhood V in the window" **once per neighbourhood** — the first step of the job, about 90,000 neighbourhoods for the Eastern slice — and per member only apply mutes and take the top 8. Per-member cost falls from about 3 ms to a few tenths of a millisecond, and the 16 partitions finish the slice in minutes. This is the same insight as A1 applied to the batch: do the work at neighbourhood granularity.

### Database, transactions, and Kafka

#### K1. The feed query

With `neighbourhood_id = ANY(16 ids) ORDER BY created_at DESC LIMIT 20` and an index on `(neighbourhood_id, created_at DESC)`, the planner has two shapes available:

1. **Sixteen index lookups, then sort.** Rows come back ordered within each neighbourhood, not globally, so the database must fetch *every* matching row for all 16 neighbourhoods — years of history — and sort to find the top 20. Fast in staging (small history), seconds in production for busy areas.
2. **Walk a `created_at` index backwards, filtering by neighbourhood.** Stops after 20 matches. Fast for neighbourhoods with frequent posts; for quiet ones it wades through millions of other neighbourhoods' rows before finding 20.

The plan flips between them by statistics, which is why only "some members" are slow.

Fixes:

| Fix | How | Cost |
|---|---|---|
| **Index by viewer** (chosen) | `post_audience (viewer_nbhd_id, created_at, post_id)`: one row per neighbourhood that can see the post. The feed is `WHERE viewer_nbhd_id = :mine` — one backward range scan that stops at 20 | 16x small-row write amplification; nearby-set changes need a backfill; removal handled at hydration |
| **Top-N per neighbourhood, then merge** | `unnest(:ids)` joined `LATERAL` to "top 20 for this neighbourhood", then sort 320 rows | 16 index probes per read; no extra writes. Good fallback and good for deep pagination |
| **Bound the time range** | Add `created_at > now() - interval '7 days'` | Bounds plan 1 but breaks for quiet neighbourhoods and deep scrolling |

**Pagination.** Keyset on the full sort key, with a tie-breaker:

```sql
SELECT post_id, created_at, kind
  FROM post_audience
 WHERE viewer_nbhd_id = :nbhd
   AND (created_at, post_id) < (:cursorCreatedAt, :cursorPostId)
 ORDER BY created_at DESC, post_id DESC
 LIMIT 20;
```

`OFFSET` is wrong twice over: cost grows with depth, and in a feed where new posts arrive at the top, offset pages shift, so members see duplicates or miss posts between pages. The cursor is opaque to the client.

#### K2. Long-transaction damage

**Mechanism.** In PostgreSQL a server-side cursor lives inside a transaction, so a three-hour cursor is a three-hour transaction holding a snapshot. Vacuum may only remove dead row versions that no open snapshot could still see. The oldest snapshot in the database sets that horizon for **every table**, not only the one being read. For three hours, every update and delete anywhere — feed counters, sessions, the queue table — leaves dead tuples that autovacuum visits and cannot remove ("running all night without effect"). Tables and indexes bloat; scans read more pages; hot queue-like tables such as `digest_send` degrade worst. After the transaction ends vacuum can reclaim the space for reuse, but the files generally do not shrink without a rewrite.

**On the replica.** The replica applies WAL from the primary, including vacuum's removal of row versions. If a replica query's snapshot still needs those versions, replay must wait; after `max_standby_streaming_delay` (30 seconds by default) the replica cancels the query: "canceling statement due to conflict with recovery". `hot_standby_feedback = on` makes the replica report its oldest snapshot to the primary so that the primary does not remove those rows — the cancellations stop, and the bloat problem is back on the primary, now caused by a replica. Raising the standby delay instead lets replay fall behind, so the replica serves increasingly stale data.

**Correct pattern.** Keyset pages: each page is an independent, millisecond-scale query with its own snapshot (section 4.2). No snapshot lives longer than a chunk. Read from a replica if freshness within a few seconds is acceptable — it is for a digest — and it now works because each query is short.

**Guards.**
- `idle_in_transaction_session_timeout` and `statement_timeout` for the batch role.
- Alert on the age of the oldest transaction (`pg_stat_activity.xact_start`) and of the oldest `backend_xmin`; also on replication slots holding the horizon back.
- Dead-tuple ratio and autovacuum duration on the hot tables.
- Code review rule: no cursor readers and no single-statement scans over large tables in services that share a database with online traffic.

#### K3. Retention cleanup

A single `DELETE` of 360 million rows:

- **WAL**: every deleted row and every index entry is logged — hundreds of gigabytes in one transaction.
- **Replicas**: they must replay it all; replication lag grows to minutes or hours, so replica reads go stale and failover safety is reduced.
- **Vacuum**: deletion only marks rows dead. The space is reclaimed later by vacuum, and until then scans read through the dead rows. The delete is itself a long transaction, with the horizon effect from K2.
- **Concurrency**: row locks are held to the end; if it fails after 50 minutes, the rollback is as expensive and nothing was achieved.

**Design:** partition `notification_log` by day and **drop the oldest partition**. That is a catalogue change with no row-level WAL and no vacuum debt. Dropping needs a brief exclusive lock on the parent; on recent PostgreSQL versions, detaching the partition concurrently first and then dropping it avoids blocking queries on the parent. Create future partitions ahead of time and alert if tomorrow's is missing. (Topic 01, K2 uses the same approach for the outbox.)

**Fallback when repartitioning is not possible:** delete in small batches in separate transactions — a few thousand rows selected by key, a pause between batches, throttled on replication lag — as a chunked, restartable job, and plan the migration to a partitioned table (create it alongside, dual-write, backfill, swap).

#### K4. Duplicate notifications

**Causes** (independent, and several are usually present at once):
1. Kafka redelivery: the consumer sent the push, then lost its partition or crashed before committing the offset.
2. The fan-out worker retried a page of members after a partial failure and re-produced requests it had already produced.
3. An application-level retry after a timeout in which the provider had in fact accepted the first attempt.
4. Two events for one logical occurrence: `post.created` and a quick `post.edited`, both mapped to "new post".
5. Two audience paths to the same member: the member's neighbourhood and a group they also belong to.
6. Real-time push plus the same post in the digest.
7. A duplicate job run (J1, J2).
8. Stale device tokens: an old and a new token for the same handset after a reinstall — two successful sends, one phone.
9. Redelivery from a retry topic after an attempt that timed out but succeeded.

**Dedup key.** It must identify the *logical notification for a member on a channel*, independent of which event or attempt produced it: `{userId}:{channel}:{type}:{subjectId}`, for example `u123:push:new_post:88120034`. Never use the Kafka offset or a per-attempt UUID. For the digest: `(send_date, user_id)`.

**Store and window.** Redis `SET NX EX` with a 48-hour TTL for pushes: long enough to cover retries, redrives, and the next digest build (which checks the same keys so a pushed post is not repeated). Memory is roughly 300M/day x 2 days x about 100 bytes = 60 GB across the cluster. Redis replication is asynchronous, so a failover can lose recent keys and let a rare duplicate through — acceptable for a push. The digest uses the database primary key because there the guarantee matters. The audit log is written asynchronously and is not on the decision path.

**Ordering of reserve and send.**

| Order | Crash between the two steps | Semantics |
|---|---|---|
| Reserve the key, then send | Key exists, nothing sent, redelivery is treated as a duplicate: **lost** | At-most-once |
| Send, then record | Sent, no key, redelivery sends again: **duplicate** | At-least-once |

Per class (A6): replies and new-post pushes reserve first (the script in section 4.4). Urgent alerts check for a recorded send, send with a collapse identifier, then record. The digest claims its row before sending.

**Provider help.** APNs accepts a collapse identifier (`apns-collapse-id`) and FCM a collapse key or notification tag: a later notification with the same identifier replaces the earlier one on the device instead of adding a second. Setting it to the dedup key makes an at-least-once duplicate invisible, and it is the tool for crisis bundling (K7). Cause 8 is fixed by token hygiene: one active token per device installation, and removal when the provider reports a token as unregistered.

#### K5. Rate limits

**Per-member cap** (8 non-urgent pushes per local day): enforced in the gate, before channel fan-out, with a Redis counter keyed by member and local date, incremented in the same Lua script as the dedup reservation (section 4.4). It is a business rule about the member, so it sits where the member's whole stream is visible.

**Provider limit** (5,000 emails/s): enforced in the sender, the last hop before the provider, with a token bucket. Each sender pod gets a share of the quota (static division, or a shared limiter if pod counts change often). It is a property of the dependency, so it sits next to the dependency.

**The 9th push.** Two threads each read the counter as 7, each decide "under the cap", each increment: 9. Check-then-act across two round trips. Fixes:
1. **Make it atomic**: increment first and compare the result inside one script or command sequence — the counter can never be read stale.
2. **Remove the concurrency**: key the topic by `user_id` so one member's notifications are in one partition and processed serially by one thread.

Do both; the first is the guarantee, the second also preserves per-member ordering.

**Over the cap.** Not silently dropped. The notification is recorded as `SUPPRESSED`; the dedup key remains, so it cannot slip through later as a push, and the digest builder may include the post. The count of suppressed notifications per member per day is a product metric: if it is high, the cap or the triggers are wrong.

**Holding a consumer to a rate.** Do not `sleep` for long on the listener thread (topic 01, K6 covers why). Instead:
- Keep `max.poll.records` small relative to the pod's rate share, so a full batch drains in a few seconds. With 20 pods sharing 5,000/s, each has 250/s; 200 records take under a second.
- Acquire a permit per send with a bounded wait; worst-case batch time stays far below `max.poll.interval.ms`.
- When the provider returns throttling errors, **pause** the listener container (it keeps polling without fetching, so it stays in the group), back off, and resume at a reduced rate, increasing gradually on success. A tight retry loop against a throttling provider makes the throttling worse.

For the digest path the queue is a table, so the same token bucket simply slows the claim loop; nothing can time out.

#### K6. Poison notifications

| Class | Examples | Handling |
|---|---|---|
| Malformed message | Cannot deserialise, unknown type | Dead-letter topic immediately; no retries (topic 04) |
| Deterministic processing bug | Template throws on a deleted author | Not retryable. Dead-letter with the stack trace, alert on dead-letter rate, replay after the fix if still within expiry |
| Permanent recipient failure | Device token unregistered, hard email bounce, member deleted | Not an error to retry and not a dead letter: act on it. Remove the token, add the address to a suppression list, record `FAILED` |
| Transient failure | Provider 5xx, timeout, throttling | Retry with backoff on a retry tier, bounded by the notification's expiry |
| Expired | Retries exhausted, or past `expiresAt` | Drop and record `EXPIRED`. A "new reply" push three hours late is worse than none |

**Why not retry everything ten times.** Permanent failures never succeed, so the retries are pure load. Blocking retries stall the partition, so one bad notification delays every member behind it. Retries multiply traffic to a provider that is already struggling. And a successful late retry delivers something stale. The 3% unregistered-token rate is steady-state housekeeping, not an incident; treating it as retryable would add 30% more provider calls.

**Stale content.** The digest row stores post **ids**. The sender hydrates them at send time against current state and drops removed posts, deleted or blocked authors, and newly muted ones; if fewer than three remain, the digest is recorded as `SKIPPED`. Validate at the last responsible moment, not at build time. The same check applies to pushes: verify the subject still exists when sending.

**Inside a Spring Batch chunk.** Without fault tolerance, one failing member fails the step and the job: the slice stops at that chunk and 15 million members wait on one bad row — the batch equivalent of a blocked partition. With a skip policy, the item is isolated by the scan described in J4, skipped, and recorded; `skipLimit` distinguishes "a few bad rows" from "a bug". The Kafka analogue is the dead-letter topic; the batch analogue is the skip table plus a repair job.

#### K7. Priority and fan-out

**Isolation.** The urgent alert must not share any queue with bulk work:
- Separate topics (`notify.urgent`, `notify.standard`), separate consumer groups, separate deployments with their own CPU and connection pools, and separate channel topics for the push senders. A priority field inside one topic does not help: an urgent message still waits behind everything ahead of it in its partition.
- Digests are not in Kafka at all; they sit in `digest_send`. What they still share with the urgent path is the member database, Redis, and the preference cache, so the digest senders' read rate is bounded and the urgent lane has reserved capacity (bulkheads, topic 06).
- Alert on urgent-lane lag in seconds, with a threshold well under the 30-second target, and scale that lane independently.

**Fan-out without a long callback.** One post event becomes about 16 `fanout` messages, one per audience neighbourhood. A worker handles one message by reading one page of 500 members (`WHERE neighbourhood_id = :n AND user_id > :cursor ORDER BY user_id LIMIT 500`), producing 500 notification requests, and, if the page was full, producing a continuation message carrying the new cursor. Each callback is tens of milliseconds; a worker crash loses at most a page, which is redone and deduplicated by key. Five thousand recipients is ten pages, spread over several neighbourhoods and workers: well under a second.

**[Staff] Crisis volume.** "Never suppress urgent alerts" should mean a member never *misses the information*, not that every post makes the phone buzz. During an incident:
- The first few urgent posts in an area are pushed individually.
- Beyond a threshold in a window (say three in ten minutes for the same area), switch to an **incident notification** with a stable collapse identifier: the device shows one notification that updates ("14 new updates about the fire near Oak Park") rather than a stack of sixty, with a new alert sound at most every few minutes.
- Alerts from verified agencies — evacuation orders — bypass bundling and travel in their own lane.
- Volume per member per hour is a monitored metric with a page, because by the time the pipeline is lagging, members have already turned notifications off.

The trade-off to state: bundling delays individual updates by minutes in exchange for keeping the channel usable. For a safety product, members disabling notifications is the worst outcome.

#### K8. [Staff] Exactly one digest per member per day

| Hop | Prevents a duplicate | Prevents a loss |
|---|---|---|
| Scheduler tick | ShedLock, database time | Catch-up window in `dueAt`; several launcher pods; alert on a due slice with no job instance |
| Job launch | Job instance identity `(tz, sendDate)` in the job repository | Launcher retries on the next tick until an instance exists |
| Partition and chunk | Disjoint buckets; stable keyset predicate; processor without side effects | Chunk progress committed with the rows; stale-execution reconciler; restart resumes unfinished partitions |
| Send request | `digest_send` primary key, `ON CONFLICT DO NOTHING` | Skip table and repair pass for skipped members; reconciliation count: subscribers in slice = rows + filtered + skipped |
| Queue claim | `PENDING -> SENDING` under `SKIP LOCKED`; the final update is conditional on `SENDING` | Rows stay `PENDING` until claimed; sweeper finds stuck `SENDING` rows |
| Provider call | Nothing, unless the provider offers an idempotency token — most email APIs do not; check yours | Bounded retry on errors that are definitely "not accepted" (connection refused, explicit throttling) |
| Mailbox delivery | Outside your control | Bounce and complaint feedback into the suppression list |

**Where exactly-once ends.** Up to and including the claim, every hop is protected by a unique key or a conditional update in one database, so duplicates and losses are both closed. The provider call is the one step that cannot be made atomic with the row: if the sender times out or dies after the provider accepted the message, the row is `SENDING` and the truth is unknown.

- Re-send unknown outcomes: no member misses a digest; a small number get two.
- Do not re-send: nobody gets two; a small number get none.

**Choice: do not re-send.** A second identical email reads as spam, and complaints damage deliverability for every other member; a missed digest is replaced by tomorrow's. Rows become `UNKNOWN`, are counted, and are alarmed on if they exceed a small fraction of a slice. The opposite choice is correct for a different message — a password reset or an evacuation notice — which is why the guarantee is chosen per class (A6) and not once for the platform.

Finally, **prove it daily**: per slice, compare subscriber count against `SENT + SKIPPED + FAILED + UNKNOWN + filtered`; any gap is a loss, and any member with provider-side evidence of two sends is a duplicate. Guarantees that are not measured decay.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Members get N identical digests, N = pod count | `@Scheduled` runs in every JVM | Schedule in one deployment under a lock; job-instance identity; per-member unique key |
| Duplicates despite ShedLock | `lockAtMostFor` shorter than the work, or a paused holder | Lock only a short launcher; make the work idempotent; database time |
| Batch job OOM, or everything re-sent after a failure | One transaction around the whole slice; remote call inside it | Chunked step; rows committed per chunk; send downstream of the commit |
| Restart refused with "already running" | Crashed execution still `STARTED` | Reconcile stale executions to `FAILED`, then restart |
| Half the slice silently skipped | Offset paging over a predicate the writer mutates | Keyset paging on an immutable key; record completion elsewhere |
| Duplicated or skipped members under threads | Shared stateful reader | Partition with step-scoped readers |
| Autovacuum ineffective, tables bloated after a batch night | Hours-long cursor holds the snapshot horizon | Short keyset queries; transaction-age alerts |
| "Conflict with recovery" on the replica | Long replica query versus WAL replay | Short queries; avoid leaning on `hot_standby_feedback` |
| Feed query slow for some neighbourhoods | `IN` list plus `ORDER BY ... LIMIT` cannot stop early | Index by viewing neighbourhood; keyset cursor |
| Nightly delete causes replica lag | Mass delete in one transaction | Daily partitions, drop the oldest |
| Same push twice | Redelivery, retries, multiple event sources, stale tokens | Logical dedup key; reserve-or-record order by class; collapse identifiers |
| Member exceeds the daily cap | Check-then-increment race | Atomic increment and compare; key the topic by member |
| Urgent alert late during digest hour | Shared queue or shared capacity with bulk | Separate lanes end to end; reserved capacity |
| One bad item stalls a slice or partition | Poison item with blanket retries | Classify; skip or dead-letter; act on permanent recipient failures |
