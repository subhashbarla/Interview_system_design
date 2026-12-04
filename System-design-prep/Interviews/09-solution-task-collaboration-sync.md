# 09 — Solution: Task Collaboration and Real-Time Sync (Asana)

Staff-level reference guide for `09-problem-task-collaboration-sync.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Every edit is a small, field-scoped **command** with a client-generated operation id. The server applies it in one short transaction that (1) records the operation id, (2) takes the next value of a per-project sequence counter, (3) runs a targeted single-statement update (never "load entity, set, save"), and (4) appends a row to a per-project change log that doubles as the outbox. The change log is shipped to Kafka and fanned out to WebSocket gateways. Clients treat the socket as a hint: they apply events strictly in sequence, fetch missing ranges from the change log, and fall back to a snapshot when too far behind. Reads are a fixed number of set-based queries, not entity graphs.

Cross-references: outbox and CDC mechanics, dual-write and Kafka reordering causes are topic 01; lock ordering and hot rows are topic 03; isolation levels are topic 05; reconnect storms and slow sockets are topic 32.

---

## 1. High-level design

```
  Web / desktop / mobile clients (local project replica, optimistic apply)
        |  HTTPS: commands, snapshot, catch-up            ^  WebSocket: change events
        v                                                 |
  +--------------------+                         +--------------------+
  |   API Gateway      |                         |  Sync Gateways     |  ~60 nodes,
  +---------+----------+                         |  (Netty WebSocket) |  ~35k sockets each
            |                                    +---------^----------+
            v                                              | gRPC stream per gateway
  +--------------------+     subscription registry  +------+-------------+
  |  Task Service      |     project -> gateways    |  Feed Dispatchers  |
  |  Spring Boot 3     |<------- Redis ------------>|  (Kafka consumers) |
  |  command handlers  |                            +------^-------------+
  +---------+----------+                                   |
            | one local tx: applied_op + project_sync      |
            |   + task / project_task + project_change     |
            v                                              |
  +------------------------------+   CDC on project_change |
  | PostgreSQL, sharded by       |-------------------------+
  | workspace_id                 |      Kafka topic project.changes
  | primary + replicas per shard |      key = project_id, 64 partitions
  +------------------------------+
```

### Write flow (one edit)

1. The client applies the edit locally and sends `POST /v1/tasks/{id}/ops` with an `opId`.
2. Task Service routes to the workspace's shard and runs one transaction (3–5 ms):
   - insert `applied_op`; zero rows inserted means a retry, so return the stored result;
   - for each project the task belongs to, in ascending `project_id`: `UPDATE project_sync SET seq = seq + 1 ... RETURNING seq`;
   - run the command's targeted `UPDATE` on `task` or `project_task`;
   - insert one `project_change` row per affected project, carrying `seq`, `opId`, the task's new `version` and a field-level patch.
3. Commit; return `{version, projectSeqs}` to the caller.
4. CDC publishes each `project_change` row to Kafka (key `project_id`).
5. A dispatcher looks up which gateways have viewers of that project and forwards the event; each gateway writes it to the subscribed sockets.

### Read flow (open a project)

1. Client opens the socket and subscribes to project P; it buffers incoming events.
2. Client calls `GET /v1/projects/P/snapshot`. The server reads `project_sync.seq` and the tasks in one consistent read (section 5, A6) and returns `{seq: S, tasks}`.
3. Client discards buffered events with `seq <= S`, applies the rest in order, and is live.
4. After a disconnect: `GET /v1/projects/P/changes?after=<last applied seq>`.

---

## 2. Low-level design

### API contracts

```
POST /v1/tasks/{taskId}/ops
Body: { "opId": "<uuid>", "type": "SET_FIELD", "field": "due_on", "value": "2026-12-05" }
      { "opId": "<uuid>", "type": "SET_DESCRIPTION", "baseRev": 7, "value": "..." }
      { "opId": "<uuid>", "type": "ADD_TAG", "tagId": 88 }
200:  { "taskId": 91, "version": 42, "projectSeqs": { "5001": 18344 }, "applied": true }
409:  { "code": "STALE_BASE", "currentRev": 9, "currentValue": "..." }      # description only

POST /v1/projects/{projectId}/tasks/{taskId}/move
Body: { "opId": "<uuid>", "sectionId": 12, "afterTaskId": 77 }             # null = top of section
200:  { "rank": "Lk", "projectSeqs": { "5001": 18345 } }

POST /v1/bulk-ops
Body: { "opId": "<uuid>", "projectId": 5001, "taskIds": [...], "op": { "type": "SET_FIELD", ... } }
202:  { "jobId": "b_7781" }                                                # progress via GET /v1/bulk-ops/{jobId}

GET  /v1/projects/{projectId}/snapshot?cursor=<opaque>&limit=500
200:  { "seq": 18340, "tasks": [ ... ], "nextCursor": "..." }

GET  /v1/projects/{projectId}/changes?after=18340&limit=500
200:  { "changes": [ {"seq": 18341, ...} ], "latestSeq": 18345 }
410:  { "code": "RESYNC_REQUIRED" }                                        # older than retention

WebSocket /v1/sync
  client -> { "subscribe": 5001, "afterSeq": 18340 }
  server -> { "projectId": 5001, "seq": 18341, "opId": "<uuid>", "taskId": 91,
              "taskVersion": 42, "type": "TASK_PATCHED", "patch": { "due_on": "2026-12-05" } }
```

### Schemas (PostgreSQL, per shard; shard key `workspace_id`)

```sql
CREATE TABLE task (
    task_id          BIGINT PRIMARY KEY,
    workspace_id     BIGINT      NOT NULL,
    name             TEXT        NOT NULL,
    description      TEXT,
    description_rev  INT         NOT NULL DEFAULT 0,     -- compare-and-set for long text
    assignee_id      BIGINT,
    due_on           DATE,
    completed        BOOLEAN     NOT NULL DEFAULT false,
    completed_at     TIMESTAMPTZ,
    parent_task_id   BIGINT,
    deleted_at       TIMESTAMPTZ,                         -- tombstone, see K1
    version          BIGINT      NOT NULL DEFAULT 0,      -- bumped by every change; clients order by it
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- "My Tasks": open tasks of one user in a workspace, by due date. Partial: completed tasks are most of the table.
CREATE INDEX ix_task_my_open ON task (workspace_id, assignee_id, due_on)
    WHERE completed = false AND deleted_at IS NULL;
-- Subtask counts and listings.
CREATE INDEX ix_task_parent ON task (parent_task_id) WHERE parent_task_id IS NOT NULL;

-- Membership and order. One row per (project, task); a task may be in several projects.
CREATE TABLE project_task (
    project_id  BIGINT NOT NULL,
    task_id     BIGINT NOT NULL,
    section_id  BIGINT NOT NULL,
    rank        VARCHAR(64) COLLATE "C" NOT NULL,         -- byte-order comparison, see K2
    PRIMARY KEY (project_id, task_id)
);
-- Serves the ordered project read AND guarantees no two tasks share a position.
CREATE UNIQUE INDEX ux_project_task_order ON project_task (project_id, section_id, rank);
CREATE INDEX ix_project_task_task ON project_task (task_id);     -- "which projects is this task in?"

CREATE TABLE task_tag (
    task_id BIGINT NOT NULL, tag_id BIGINT NOT NULL,
    PRIMARY KEY (task_id, tag_id)
);

-- Per-project sequence counter. The row lock is the project's write serialization point.
CREATE TABLE project_sync (
    project_id BIGINT PRIMARY KEY,
    seq        BIGINT NOT NULL DEFAULT 0
);

-- Change log: catch-up source for clients and the outbox for CDC.
CREATE TABLE project_change (
    project_id    BIGINT      NOT NULL,
    seq           BIGINT      NOT NULL,
    op_id         UUID        NOT NULL,
    actor_id      BIGINT      NOT NULL,
    type          VARCHAR(32) NOT NULL,                   -- TASK_PATCHED, TASK_MOVED, BULK_PATCHED, RESYNC ...
    task_id       BIGINT,
    task_version  BIGINT,
    patch         JSONB       NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, seq, created_at)
) PARTITION BY RANGE (created_at);                        -- weekly partitions, 5 kept

-- Command idempotency; purged after 7 days.
CREATE TABLE applied_op (
    op_id      UUID PRIMARY KEY,
    result     JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Key classes: Command and Observer

```java
/** Command pattern: every edit is a small, serializable intent, not a replacement object. */
public sealed interface TaskCommand
        permits SetField, SetDescription, CompleteTask, AddTag, RemoveTag, MoveTask {
    UUID opId();          // idempotency, echo suppression, audit
    long taskId();
    long actorId();
}
public record SetField(UUID opId, long taskId, long actorId, TaskField field, Object value) implements TaskCommand {}
public record SetDescription(UUID opId, long taskId, long actorId, int baseRev, String value) implements TaskCommand {}
public record MoveTask(UUID opId, long taskId, long actorId, long projectId, long sectionId, Long afterTaskId)
        implements TaskCommand {}

/** Whitelisted columns: the enum, not the request, decides what SQL is built. */
public enum TaskField {
    NAME("name"), ASSIGNEE("assignee_id"), DUE_ON("due_on");
    private final String column;
    TaskField(String column) { this.column = column; }
    public String column() { return column; }
}

/** What a handler produced: the new task version and the patch other clients must apply. */
public record Patch(long taskId, long taskVersion, String type, Map<String, Object> fields,
                    Map<String, Object> previous /* for undo */) {}

public interface CommandHandler<C extends TaskCommand> {
    Class<C> type();
    Patch apply(C command);            // runs inside the executor's transaction
}

@Component
public class CommandHandlers {
    private final Map<Class<?>, CommandHandler<?>> byType;
    public CommandHandlers(List<CommandHandler<?>> handlers) {
        this.byType = handlers.stream().collect(Collectors.toMap(CommandHandler::type, Function.identity()));
    }
    @SuppressWarnings("unchecked")
    public <C extends TaskCommand> CommandHandler<C> forCommand(C c) {
        return (CommandHandler<C>) Objects.requireNonNull(byType.get(c.getClass()), "no handler");
    }
}
```

Observer appears at system level: a client **subscribes** to a project; the change log is the subject; gateways are the notifiers. Inside the JVM, application events are used only for non-critical, non-durable reactions (section 5, J6).

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Store | PostgreSQL sharded by `workspace_id` | A task, all its project memberships, the counters and the change log commit in one local transaction | **Shard by `project_id`**: multi-homed tasks span shards. **Document store**: whole-document writes recreate the lost-update problem and make reordering awkward |
| Write path | Field-scoped commands, targeted SQL via `JdbcClient` | No read-modify-write, no full-column updates, idempotent retries | **JPA entity `save`**: full-column `UPDATE`, persistence-context cost (J3, J4). JPA is still fine for low-contention admin entities |
| Read path | Fixed number of set-based queries into DTOs | Predictable query count regardless of project size | **Entity graph + Jackson**: N+1 (J1). **GraphQL resolvers without batching**: N+1 by another name |
| Ordering | Fractional string ranks, unique index, server-computed | A move writes one row | **Integer positions**: O(n) row updates per move, lock storms. **Floats**: precision exhausted after about 50 halvings |
| Sequencing | Counter row per project in the write transaction | Gap-free, commit-ordered sequence; clients can detect loss | **Sequence/identity ids**: neither gap-free nor commit-ordered. **Downstream sequencer**: kept as the escape hatch for giant projects (A7) |
| Feed transport | Change-log table + CDC to Kafka | Atomic with the edit (topic 01); replayable | **Publish from an after-commit hook**: loses events on crash (J6) |
| Fan-out | Dispatchers + Redis subscription registry + gateway streams | Each gateway receives only what its sockets need | **Every gateway consumes everything**: 60x duplicate consumption. **Redis Pub/Sub as the only path**: at-most-once, no replay; acceptable only because clients can catch up, and still worse operationally |
| Text conflicts | Compare-and-set on `description_rev`, client-side merge | Simple, correct, rare conflicts | **OT/CRDT**: right for a document editor, heavy for a task description |

---

## 4. Production code and configuration

### 4.1 Command executor: idempotent, ordered locks, change log in the same transaction

```java
@Service
public class CommandService {                               // not transactional: owns retries
    private final CommandExecutor executor;                  // separate bean, so the proxy applies (topic 01, J2)
    private final RetryTemplate retry = RetryTemplate.builder()
            .maxAttempts(3)
            .retryOn(List.of(DuplicateKeyException.class,          // rank collision (K2)
                             CannotAcquireLockException.class))    // deadlock victim / lock timeout
            .exponentialBackoff(10, 2.0, 80, true)
            .build();

    public OpResult submit(TaskCommand cmd) {
        return retry.execute(ctx -> executor.execute(cmd));  // each attempt is a new transaction
    }
}

@Component
class CommandExecutor {
    private final JdbcClient jdbc;
    private final CommandHandlers handlers;
    private final ObjectMapper json;

    @Transactional(timeout = 3)
    public OpResult execute(TaskCommand cmd) {
        // 1. Idempotency. A concurrent duplicate blocks on the PK, then inserts 0 rows.
        int fresh = jdbc.sql("INSERT INTO applied_op (op_id) VALUES (:id) ON CONFLICT DO NOTHING")
                        .param("id", cmd.opId()).update();
        if (fresh == 0) return storedResult(cmd.opId());

        // 2. Sequence numbers, in ascending project id: one global lock order, so no deadlocks (K4).
        //    Holding these row locks until commit makes seq order equal commit order.
        List<Long> projectIds = jdbc.sql(
                "SELECT project_id FROM project_task WHERE task_id = :t ORDER BY project_id")
                .param("t", cmd.taskId()).query(Long.class).list();
        Map<Long, Long> seqs = new LinkedHashMap<>();
        for (long projectId : projectIds) {
            long seq = jdbc.sql("""
                    INSERT INTO project_sync (project_id, seq) VALUES (:p, 1)
                    ON CONFLICT (project_id) DO UPDATE SET seq = project_sync.seq + 1
                    RETURNING seq""")
                    .param("p", projectId).query(Long.class).single();
            seqs.put(projectId, seq);
        }

        // 3. The edit itself: one targeted statement (handlers below).
        Patch patch = handlers.forCommand(cmd).apply(cmd);

        // 4. Change log rows: catch-up source and outbox.
        for (var e : seqs.entrySet()) {
            jdbc.sql("""
                    INSERT INTO project_change
                        (project_id, seq, op_id, actor_id, type, task_id, task_version, patch)
                    VALUES (:p, :seq, :op, :actor, :type, :task, :ver, CAST(:patch AS jsonb))""")
                .param("p", e.getKey()).param("seq", e.getValue())
                .param("op", cmd.opId()).param("actor", cmd.actorId())
                .param("type", patch.type()).param("task", patch.taskId())
                .param("ver", patch.taskVersion()).param("patch", toJson(patch.fields()))
                .update();
        }

        OpResult result = new OpResult(patch.taskId(), patch.taskVersion(), seqs, true);
        jdbc.sql("UPDATE applied_op SET result = CAST(:r AS jsonb) WHERE op_id = :id")
            .param("r", toJson(result)).param("id", cmd.opId()).update();
        return result;
    }
    // storedResult(...), toJson(...) omitted
}
```

Membership can change between reading `projectIds` and taking the locks (the task is added to another project concurrently). The add-to-project command takes the same counters, so re-reading membership after step 2 and retrying on a difference closes the gap; it is rare enough to handle by retry rather than by a task-level lock.

### 4.2 Handlers: targeted updates, no read-modify-write

```java
@Component
class SetFieldHandler implements CommandHandler<SetField> {
    private final JdbcClient jdbc;
    @Override public Class<SetField> type() { return SetField.class; }

    @Override
    public Patch apply(SetField c) {
        String col = c.field().column();                               // from the enum whitelist
        // Last writer wins per field. Only this column is written, so concurrent edits
        // to other fields are untouched. The previous value is captured for undo.
        record Row(long version, Object previous) {}
        Row row = jdbc.sql("""
                UPDATE task t SET %1$s = :v, version = t.version + 1, updated_at = now()
                  FROM (SELECT task_id, %1$s AS previous FROM task WHERE task_id = :id FOR UPDATE) old
                 WHERE t.task_id = old.task_id AND t.deleted_at IS NULL
             RETURNING t.version, old.previous""".formatted(col))
                .param("v", c.value()).param("id", c.taskId())
                .query((rs, n) -> new Row(rs.getLong(1), rs.getObject(2)))
                .optional().orElseThrow(() -> new TaskGoneException(c.taskId()));
        return new Patch(c.taskId(), row.version(), "TASK_PATCHED",
                         Map.of(col, c.value()), Collections.singletonMap(col, row.previous()));
    }
}

@Component
class SetDescriptionHandler implements CommandHandler<SetDescription> {
    private final JdbcClient jdbc;
    @Override public Class<SetDescription> type() { return SetDescription.class; }

    @Override
    public Patch apply(SetDescription c) {
        // Compare-and-set: long text must not be silently overwritten.
        Optional<Long> version = jdbc.sql("""
                UPDATE task SET description = :v, description_rev = description_rev + 1,
                                version = version + 1, updated_at = now()
                 WHERE task_id = :id AND description_rev = :base AND deleted_at IS NULL
             RETURNING version""")
                .param("v", c.value()).param("id", c.taskId()).param("base", c.baseRev())
                .query(Long.class).optional();
        if (version.isEmpty()) throw new StaleBaseException(c.taskId());   // 409 with current text
        return new Patch(c.taskId(), version.get(), "TASK_PATCHED",
                         Map.of("description", c.value(), "description_rev", c.baseRev() + 1), Map.of());
    }
}
```

### 4.3 Fractional ranks and the move handler

```java
/** Lexicographic midpoint over base-62 digits in ASCII order (after Greenspan's fractional-indexing
 *  algorithm). Keys are fractions after an implied "0."; no key may end in '0'. */
public final class Ranks {
    private static final String DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

    /** @param a lower bound, "" for the start of the list;  @param b upper bound, null for the end. */
    public static String between(String a, String b) {
        if (b != null) {
            int n = 0;                                          // strip the common prefix (a padded with '0')
            while (n < b.length() && (n < a.length() ? a.charAt(n) : '0') == b.charAt(n)) n++;
            if (n > 0) return b.substring(0, n) + between(n < a.length() ? a.substring(n) : "", b.substring(n));
        }
        int da = a.isEmpty() ? 0 : DIGITS.indexOf(a.charAt(0));
        int db = b != null ? DIGITS.indexOf(b.charAt(0)) : DIGITS.length();
        if (db - da > 1) return String.valueOf(DIGITS.charAt((da + db + 1) >>> 1));
        if (b != null && b.length() > 1) return b.substring(0, 1);
        return DIGITS.charAt(da) + between(a.length() > 1 ? a.substring(1) : "", null);
    }
}

@Component
class MoveTaskHandler implements CommandHandler<MoveTask> {
    private final JdbcClient jdbc;
    @Override public Class<MoveTask> type() { return MoveTask.class; }

    @Override
    public Patch apply(MoveTask c) {
        // The client states intent ("after task X"); the server resolves neighbours from committed state.
        // The project counter lock is already held, so no one else is moving tasks in this project.
        String lower = c.afterTaskId() == null ? "" : jdbc.sql("""
                SELECT rank FROM project_task
                 WHERE project_id = :p AND task_id = :after AND section_id = :s""")
                .param("p", c.projectId()).param("after", c.afterTaskId()).param("s", c.sectionId())
                .query(String.class).optional()
                .orElseThrow(() -> new AnchorMovedException(c.afterTaskId()));   // 409: client re-resolves

        String upper = jdbc.sql("""
                SELECT rank FROM project_task
                 WHERE project_id = :p AND section_id = :s AND rank > :lower AND task_id <> :t
                 ORDER BY rank LIMIT 1""")
                .param("p", c.projectId()).param("s", c.sectionId()).param("lower", lower).param("t", c.taskId())
                .query(String.class).optional().orElse(null);

        String rank = Ranks.between(lower, upper);
        // ux_project_task_order is the guarantee: a collision raises DuplicateKeyException,
        // the transaction rolls back and CommandService retries against fresh neighbours.
        jdbc.sql("""
                UPDATE project_task SET section_id = :s, rank = :r
                 WHERE project_id = :p AND task_id = :t""")
            .param("s", c.sectionId()).param("r", rank).param("p", c.projectId()).param("t", c.taskId())
            .update();
        long version = jdbc.sql("UPDATE task SET version = version + 1 WHERE task_id = :t RETURNING version")
                .param("t", c.taskId()).query(Long.class).single();
        return new Patch(c.taskId(), version, "TASK_MOVED",
                         Map.of("project_id", c.projectId(), "section_id", c.sectionId(), "rank", rank), Map.of());
    }
}
```

### 4.4 Project snapshot: five queries for any N

```java
@Service
public class ProjectSnapshotService {
    private final JdbcClient jdbc;
    private final UserDirectory users;              // cached; never a per-row query

    /** One read-only, single-snapshot transaction so that seq and rows describe the same instant (A6). */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 2)
    public Snapshot page(long projectId, SnapshotCursor cursor, int limit) {
        long seq = jdbc.sql("SELECT seq FROM project_sync WHERE project_id = :p")
                .param("p", projectId).query(Long.class).optional().orElse(0L);

        // 1. One page of tasks in display order: keyset on (section_id, rank), no OFFSET.
        List<TaskRow> rows = jdbc.sql("""
                SELECT t.task_id, t.name, t.assignee_id, t.due_on, t.completed, t.version,
                       pt.section_id, pt.rank
                  FROM project_task pt JOIN task t ON t.task_id = pt.task_id
                 WHERE pt.project_id = :p AND t.deleted_at IS NULL
                   AND (pt.section_id, pt.rank) > (:section, :rank)
                 ORDER BY pt.section_id, pt.rank
                 LIMIT :limit""")
                .param("p", projectId).param("section", cursor.sectionId()).param("rank", cursor.rank())
                .param("limit", limit).query(TaskRow.class).list();
        Long[] ids = rows.stream().map(TaskRow::taskId).toArray(Long[]::new);

        // 2–4. One query per child collection for the whole page.
        Map<Long, List<Long>> tags = groupIds(
                "SELECT task_id, tag_id FROM task_tag WHERE task_id = ANY(:ids)", ids);
        Map<Long, List<FieldValue>> fields = customFields(ids);
        Map<Long, Integer> subtaskCounts = counts("""
                SELECT parent_task_id, count(*) FROM task
                 WHERE parent_task_id = ANY(:ids) AND deleted_at IS NULL GROUP BY parent_task_id""", ids);

        // 5. Users from the directory cache (one multi-get).
        Map<Long, UserSummary> assignees = users.summaries(
                rows.stream().map(TaskRow::assigneeId).filter(Objects::nonNull).collect(Collectors.toSet()));

        return Snapshot.assemble(seq, rows, tags, fields, subtaskCounts, assignees);
    }
    // groupIds(...), customFields(...), counts(...) omitted
}
```

Sections display in their own rank order; the client sorts sections, the query only needs a stable key.

### 4.5 Bulk job: chunked, set-based, one coalesced event per chunk

```java
@Component
class BulkSetFieldJob {
    private static final int CHUNK = 500;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;            // programmatic: one short transaction per chunk
    private final BulkJobRepository jobs;

    /** Runs on a dedicated, bounded executor; never on a request thread. */
    public void run(String jobId, long projectId, List<Long> taskIds, TaskField field, Object value, long actorId) {
        List<Long> sorted = taskIds.stream().sorted().toList();             // deterministic lock order
        for (int from = jobs.resumeOffset(jobId); from < sorted.size(); from += CHUNK) {
            Long[] ids = sorted.subList(from, Math.min(from + CHUNK, sorted.size())).toArray(Long[]::new);
            int offset = from;
            tx.executeWithoutResult(status -> {
                long seq = jdbc.sql("""
                        UPDATE project_sync SET seq = seq + 1 WHERE project_id = :p RETURNING seq""")
                        .param("p", projectId).query(Long.class).single();
                // One statement for the whole chunk. The version bump is explicit:
                // a bulk statement bypasses any ORM version handling.
                List<Long> changed = jdbc.sql("""
                        UPDATE task SET %s = :v, version = version + 1, updated_at = now()
                         WHERE task_id = ANY(:ids) AND deleted_at IS NULL
                     RETURNING task_id""".formatted(field.column()))
                        .param("v", value).param("ids", ids).query(Long.class).list();
                jdbc.sql("""
                        INSERT INTO project_change (project_id, seq, op_id, actor_id, type, patch)
                        VALUES (:p, :seq, :op, :actor, 'BULK_PATCHED', CAST(:patch AS jsonb))""")
                    .param("p", projectId).param("seq", seq).param("op", UUID.randomUUID())
                    .param("actor", actorId)
                    .param("patch", bulkPatchJson(changed, field.column(), value))   // ids + one field value
                    .update();
                jobs.checkpoint(jobId, offset + ids.length);                 // same transaction: restartable
            });
        }
        jobs.complete(jobId);
    }
}
```

Tasks that also live in other projects need those projects' counters too; the job groups each chunk by project set and takes counters in ascending id order, exactly as the single-command path does.

### 4.6 Configuration

```yaml
spring:
  jpa:
    open-in-view: false                  # lazy loads outside a transaction fail loudly instead of becoming N+1
    properties:
      hibernate:
        default_batch_fetch_size: 100    # safety net for the entity-based code that remains
        jdbc.batch_size: 50
        order_inserts: true
        order_updates: true
        query.fail_on_pagination_over_collection_fetch: true   # refuse in-memory pagination (J2)
        generate_statistics: false       # true in test profiles for query-count assertions
  datasource:
    url: jdbc:postgresql://shard-07-primary/tasks?reWriteBatchedInserts=true
    hikari:
      maximum-pool-size: 10
      connection-timeout: 1000
      data-source-properties:
        options: "-c lock_timeout=500 -c statement_timeout=2000 -c idle_in_transaction_session_timeout=5000"
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Sharding key

| Key | Good | Bad |
|---|---|---|
| `workspace_id` | A task, every project it belongs to, the user's "My Tasks" and the change log are on one shard, so every command is one local transaction | Tenant sizes are heavily skewed: a few workspaces are thousands of times larger than the median |
| `project_id` | Project reads and the per-project feed are single-shard | A multi-homed task spans shards: every edit becomes a distributed write; "My Tasks" is scatter-gather |
| `task_id` | Uniform | Project reads, ordering and sequencing are all scatter-gather; the membership table has no natural home |

**Choose `workspace_id`.** Collaboration never crosses a workspace boundary, so the tenant is the largest unit that needs transactional consistency. What you give up is uniformity. Mitigations: map workspaces to shards through a directory (not a hash) so a large tenant can be placed alone and moved (the online move is topic 31); for the very largest, sub-shard within the tenant by `project_id` and accept that their multi-homed edits use an outbox-driven second step.

#### A2. Where the sequence comes from

| Source | Gap-free | Matches commit order | Cost |
|---|---|---|---|
| (a) Counter row per project, incremented in the write transaction | Yes: a rollback undoes the increment | Yes: the row lock is held until commit, so the holder of `seq = n` commits before anyone can take `n + 1` | All writes to one project are serialized through one row lock (K4) |
| (b) Sequence or identity column on the change table | No: sequence values are not rolled back | No: a transaction that took a lower value can commit later (the skipped-id race in topic 01, K2) | None on the write path, which is why it is tempting |
| (c) Downstream sequencer (single consumer per Kafka partition numbers events per project) | Yes | Yes, if the input is commit-ordered (CDC) | The write response cannot return the sequence; the sequencer is stateful and must persist its counters atomically with its output |

Why it matters: the client's only way to know it missed something is "I have 41 and received 43". That test is only sound if 42 definitely exists and will never appear after 43 was readable. (b) fails both conditions: a reader can see 43, conclude "caught up", and never learn about 42.

**Choice:** (a) by default — it is the simplest design that is actually correct, and a typical project sees a few writes per second. (c) is the escape hatch for projects whose write rate exceeds what one row lock can carry (A7).

#### A3. Fan-out routing

- **Every gateway consumes the whole topic and filters:** each node needs its own consumer group, so 60 nodes each read and deserialize all 12,000 events/s to deliver the small fraction relevant to their sockets. Cost grows with nodes times total traffic, and adding gateways makes it worse.
- **Chosen: dispatchers with a subscription registry.** When the first socket on gateway G subscribes to project P, G adds itself to the Redis set `sub:{P}` (and removes itself when the last one leaves; entries carry a TTL refreshed by heartbeat, so a dead gateway disappears). A small pool of dispatcher consumers (one consumer group, partitions keyed by project) reads each event once, looks up `sub:{P}` (cached locally for a second or two) and forwards the event over a long-lived, ordered gRPC stream to each listed gateway. Most projects have no live viewers, so most events are dropped at the dispatcher after one lookup.
- **Redis Pub/Sub channel per project:** simple, and gateways subscribe only to what they need, but delivery is at-most-once with no replay. That is tolerable here only because clients detect gaps; it still moves a correctness-relevant hop onto a system with no backpressure.

Sizing: 2 million sockets at about 35,000 per node is roughly 60 gateways. Peak pushes are about 12,000 project events/s x 4 viewers = 48,000/s, under 1,000/s per node.

A stale registry entry is harmless in both directions: an extra entry wastes one message; a missing entry causes a gap the client repairs through catch-up.

#### A4. Single points of failure

| Component | What users see when it fails | Mitigation |
|---|---|---|
| Task Service pod | Nothing (stateless) | Retries carry the same `opId` |
| Shard primary | Edits for the workspaces on that shard fail for 10–30 s; reads continue from replicas | Synchronous standby, automated failover |
| CDC connector / Kafka | Edits succeed; other viewers stop seeing them live | Events are safe in `project_change`; alert on change-log-to-Kafka lag; slot guard rails as in topic 01 |
| Dispatchers | Same as above | Stateless consumers; restart resumes from committed offsets; duplicates are dropped by clients (`seq <= last`) |
| Redis registry | Dispatchers cannot route | Fail open for a short period using the local cache; gateways re-register on reconnect; Redis replicas |
| A gateway node | Its 35,000 sockets drop and reconnect elsewhere | Jittered reconnect backoff; catch-up by sequence, not full reload (see topic 32 for the storm itself) |

**Whole real-time path down for ten minutes:** editing and loading still work, because neither depends on Kafka or the gateways. Clients notice the socket is gone (or that no heartbeat carrying `latestSeq` arrived) and switch to **polling the catch-up endpoint** every few seconds per open project. When the path returns, they resubscribe with `afterSeq` and continue. The property to state: the durable change log in the database is the source of truth for sync; the socket only makes it fast.

#### A5. Consistency versus availability

- **Strong (primary, transactional):** applying a command, sequence allocation, ordering, uniqueness of ranks, idempotency.
- **Convergent:** what other viewers see (bounded by propagation lag), search, notifications, activity feeds.

**Edit then reload from a replica:** the replica may not have the edit yet. The user sees their change vanish, and a client that then goes live could overwrite its optimistic state with older data.

Fix without primary reads for everyone: the command response returned `projectSeqs`. The client remembers the highest sequence it has caused or seen per project and sends it as `minSeq` with the snapshot request. The snapshot service reads `project_sync.seq` on the replica; if it is below `minSeq`, it either waits briefly for the replica to catch up (tens of milliseconds, bounded) or routes that one request to the primary. Either way the client still protects itself: it never moves a task backwards, because every patch carries `taskVersion` and it ignores patches older than what it holds.

#### A6. Snapshot-to-stream handoff

The race to avoid: a change commits after the snapshot was read and before the subscription was active — it is in neither.

Protocol:
1. **Subscribe first.** Events start arriving and are buffered, not applied.
2. **Fetch the snapshot**, which returns `seq = S` together with the rows.
3. Drop buffered events with `seq <= S`; apply the rest in order; go live. If the first buffered event is beyond `S + 1`, fetch the range from the catch-up endpoint.

Why `S` is trustworthy: the writer increments the counter and changes the rows in one transaction, so any consistent read that sees `seq = S` sees exactly the effects of changes 1..S. The snapshot must therefore read the counter and the rows from **one database snapshot**: a single `REPEATABLE READ` read-only transaction in PostgreSQL (section 4.4). At `READ COMMITTED` each statement gets its own snapshot and the counter could be older than the rows, or the reverse. This also holds on a replica: the pair is consistent, merely older.

**Paginated snapshots:** pages are separate requests and cannot share a database snapshot. Each page returns its own `seq`. The client takes the **minimum** over all pages as `S` and replays every change after it. Some of those changes are already reflected in later pages; that is safe because patches are idempotent and guarded by `taskVersion` (apply only if newer than the local copy). Rows that moved between pages during loading are corrected by the replayed `TASK_MOVED` events.

#### A7. [Staff] The giant project

What breaks, in order:
1. **Counter-row contention.** A 20,000-task bulk edit plus thousands of active editors pushes the project past what one row lock carries; ordinary edits queue behind bulk chunks and hit `lock_timeout`.
2. **Fan-out amplification.** 5,000 viewers x every event; a bulk edit without coalescing is 20,000 x 5,000 = 100 million socket writes.
3. **Snapshot cost.** 100,000 tasks is 200 pages; a gateway restart makes thousands of clients ask for all of them.
4. **Shard heat.** This tenant's load lands on one shard and degrades its neighbours.

Changes:
- **For everyone:** coalesced bulk events (K7); bulk chunks yield between transactions and run at lower priority (a small pause, or a `lock_timeout` so interactive edits win); windowed loading — the client loads and subscribes to the sections on screen, not the whole project; catch-up before snapshot on reconnect.
- **For that tenant (configuration flag per project):** move sequencing downstream. The write transaction only updates the task and inserts an outbox row; a sequencer consuming the project's Kafka partition assigns `seq` and writes the change log. Writes to the project no longer serialize on a lock. The cost is that the command response has no `seq` (the client waits for its own `opId` to come back) and rank uniqueness now rests on the unique index and retry alone.
- **Isolation:** place the tenant on its own shard via the directory; give its bulk jobs their own bounded executor and connection budget so they cannot starve interactive traffic (the bulkhead idea from topic 06).

Say explicitly what you would not do: redesign the default path around the 0.01% case. The default stays simple; the flag exists and has been exercised.

### Java, Spring Boot, and concurrency

#### J1. N+1 on project load

Query count for 500 tasks:

| Source | Queries | Why |
|---|---|---|
| `findByProjectId` | 1 | The list itself |
| `assignee` | up to 1 per distinct assignee (say 30) | `@ManyToOne` is **EAGER by default** in JPA. A JPQL/derived query does not join it; Hibernate issues a secondary select per distinct id not already in the persistence context |
| `tags` | 500 | Lazy collection, initialized when Jackson calls the getter |
| `customFields` | 500 | Same |
| `subtasks` | 500 | Same — and it loads every subtask entity only for the UI to show a count; each subtask's own eager assignee can add more |

About 1,530 queries or more. At 0.4–0.6 ms per round trip that is 0.6–0.9 s spent on network hops, with the database doing almost nothing per query.

**Why it works outside a transaction:** `spring.jpa.open-in-view` is `true` by default, so the persistence context stays open until the response has been written and Jackson can trigger lazy loads during serialization. With it off, the same code throws `LazyInitializationException` — which is the better outcome, because it fails in the first test.

**What happens next:** with open-in-view the request holds its connection for the whole 0.9 s. 50 loads/s x 0.9 s = 45 connections needed against a pool of 10. Requests queue on the pool and time out, including unrelated endpoints: the pool-exhaustion chain from topic 01 (J1), started by a read path.

**Detection in CI:**
- Integration tests that assert the **number of statements** for a fixed fixture, using Hibernate statistics (`hibernate.generate_statistics=true`, `Statistics#getPrepareStatementCount`) or a datasource proxy that counts queries. Assert that the count is the same for 5 and for 500 tasks.
- `open-in-view: false` in all profiles.
- Never return entities from controllers; an ArchUnit rule that controller return types are not `@Entity` classes.
- In production: statements per request as a metric, and slow-request traces that show query counts.

#### J2. Fixing it without making it worse

**Two collection fetches in one query.** If both are `List` (bags), Hibernate refuses with `MultipleBagFetchException`. Changing them to `Set` makes the exception go away and leaves the real problem: a **Cartesian product**. 500 tasks x 5 tags x 8 custom fields = 20,000 rows, each repeating the full task columns, to materialize 500 entities. It is one query and can be slower than the N+1.

**Pagination with a collection fetch.** `LIMIT` applies to joined rows, not to tasks, so Hibernate cannot push it down. It fetches **the entire result set** and paginates in memory, logging a warning that `firstResult/maxResults` were applied in memory. On a 100,000-task project that is an out-of-memory incident. Setting `hibernate.query.fail_on_pagination_over_collection_fetch=true` turns the warning into an exception.

**What to ship** (section 4.4): a constant number of queries.
1. One page of task rows plus membership, keyset-paginated, as DTOs.
2. Tags for those ids: `WHERE task_id = ANY(:ids)`.
3. Custom field values for those ids.
4. Subtask **counts** for those ids with `GROUP BY` — a count, not a collection.
5. Assignee summaries from a cache in one multi-get.

Five queries whether N is 5 or 500, each using an index, none multiplying rows.

**`@BatchSize` versus projection:**
- `default_batch_fetch_size` (or `@BatchSize`) turns N lazy loads into N / batch-size `IN` queries. It is the right tool when the code genuinely needs managed entities (a command that loads an aggregate and its children to modify them) and as a global safety net.
- `@EntityGraph` / a single `JOIN FETCH` is right for one to-one or one small collection.
- DTO projection is right for read endpoints: no persistence context, no dirty-check snapshots, no accidental lazy loads, only the columns the screen needs. Read paths at this volume should not be entity-based at all.

#### J3. The lost update that optimistic locking was supposed to prevent

**Mechanism.** By default Hibernate's `UPDATE` for an entity writes **every mapped column**, not only the changed ones (one cached statement per entity type). Timeline:

1. Alice's request loads the task: `due_on = null, assignee = 7`.
2. Bob's request loads the task: same values.
3. Alice sets `due_on = Dec 5`; Hibernate sends `UPDATE task SET name=?, assignee_id=7, due_on='Dec 5', ... WHERE task_id=?`.
4. Bob sets `assignee = 9`; Hibernate sends `UPDATE task SET name=?, assignee_id=9, due_on=NULL, ... WHERE task_id=?`.

Bob's statement rewrites `due_on` with the stale value he loaded. Two people edited different fields and one edit vanished. It is a read-modify-write race at the row level, created by the ORM, not by the users.

**Why `@Version` alone is the wrong experience.** It converts the silent loss into an `OptimisticLockingFailureException` for whoever commits second. That is correct for genuinely conflicting edits, but here the edits do not conflict. In a collaborative product with several people on the same task, users would see spurious "someone else changed this" errors constantly, or the server would retry by reloading and reapplying — which works, but is extra round trips for something that never needed coordination.

**Fixes:**
1. **Targeted single-statement updates** (chosen; section 4.2): `UPDATE task SET due_on = :v, version = version + 1 WHERE task_id = :id`. No read, so no stale state; the row lock makes concurrent statements serialize; different columns never interfere; same-column edits resolve as last-writer-wins, which is the intended rule for scalar fields. `version` here is a change counter for clients, not a precondition.
2. **`@DynamicUpdate` plus `@Version` plus retry:** only changed columns are written, and a concurrent change triggers a retry that reapplies the command to fresh state. Reasonable where the write involves domain logic over the loaded entity.

Fields where a blind overwrite is harmful (long text) use an explicit compare-and-set on their own revision column (K1).

#### J4. Bulk edit and the persistence context

**Why it slows down as it goes.** `rankService.nextRankAtEnd` runs a query on each iteration. Before a query, Hibernate's default `AUTO` flush mode must make pending changes visible, so it **dirty-checks every managed entity** in the persistence context. After k iterations there are roughly 2k managed entities (memberships and change rows). Total work is proportional to 1 + 2 + ... + n: quadratic. Iteration 20,000 costs thousands of times what iteration 1 did.

**Why memory grows more than expected.** The persistence context keeps every loaded or saved entity **and** a snapshot copy of its loaded state for dirty checking, plus entity-entry bookkeeping and queued actions. Budget two to three times the raw entity size. None of it is collectable until the transaction ends.

**Why other users time out.** One four-minute transaction holds row locks on every membership it has touched and one connection throughout. Interactive moves in that project wait on those locks until `lock_timeout`. On PostgreSQL the long transaction also holds back vacuum.

**Batching settings:** `hibernate.jdbc.batch_size` (off unless set), `order_inserts` and `order_updates` (so statements for the same table are adjacent and can share a batch), and for PostgreSQL `reWriteBatchedInserts=true` on the JDBC URL. **`GenerationType.IDENTITY` disables insert batching**: Hibernate must execute each insert immediately to learn the generated id. Use a sequence with an allocation size (pooled optimizer) or application-generated ids.

**Rewrite** (section 4.5):
- Run it as an asynchronous job with progress, on its own bounded executor.
- Chunks of about 500 in separate short transactions, with a checkpoint written in the same transaction so the job is restartable and other users' edits interleave.
- Set-based SQL: one `UPDATE ... WHERE task_id = ANY(:ids)` per chunk rather than 500 entity updates. For ordering, compute the chunk's ranks in memory from one starting point; do not query per row.
- If entities must be used: `flush()` and `clear()` after every chunk, or use a `StatelessSession`, which has no persistence context.

**Traps with bulk statements:**
- A JPQL or native bulk update **bypasses the version increment**. Add `version = version + 1` yourself (Hibernate's HQL also has `update versioned ...`). Otherwise clients that order by `taskVersion` ignore the change.
- It also bypasses the persistence context: entities already loaded in the same transaction are now stale and may be flushed back, undoing the bulk change. Clear the context after the statement (`@Modifying(clearAutomatically = true, flushAutomatically = true)` in Spring Data).
- Entity listeners and cascades do not fire.

#### J5. Command pattern

**Why whole-object `PUT` is hostile:**
- It is read-modify-write across the network: the client sends back fields it did not intend to change, overwriting concurrent edits (J3 at the API level).
- Offline clients queue stale whole objects; replaying them later destroys everything that happened meanwhile.
- A retry cannot be distinguished from a new edit.
- The server cannot tell what the user meant, so it cannot produce a precise change event, audit entry or undo.

**Redesign** (interfaces in section 2, executor in 4.1): one small command per user intent — `SetField`, `SetDescription`, `CompleteTask`, `AddTag`, `MoveTask`. Each has one handler; the executor provides the cross-cutting parts once: idempotency, sequencing, change log.

**What a command carries:**
- `opId` (client-generated UUID): **idempotency** (`applied_op` primary key) and **echo suppression** — the same id comes back on the feed, so the originating client recognizes its own edit and confirms its optimistic state instead of applying it twice.
- The **intent**, not the outcome: "after task 77", "add tag 88", not "rank = Lk" or "tags = [1, 5, 88]". Intents merge; outcomes overwrite.
- A **precondition** only where the policy needs one (`baseRev` for descriptions).
- For **undo**: the handler returns the previous value in the `Patch`; undo is a new command (`SetField` back to the previous value) with its own `opId`, subject to the same conflict rules — not a rollback. If someone else changed the field since, the client can warn before sending it.

Further benefits: an offline queue is just a list of commands replayed in order; bulk operations wrap a command with a list of ids; the audit log is the change log.

#### J6. Observer inside the JVM

**Why the activity row is never persisted.** The default phase of `@TransactionalEventListener` is `AFTER_COMMIT`. The listener runs after the original transaction has committed but while its resources are still bound to the thread. A `@Transactional` method with the default `REQUIRED` propagation "joins" that finished transaction: the insert may be sent, but nothing ever commits it. Use `REQUIRES_NEW` for database work in an after-commit listener. Recent Spring versions (6.1 onward, as far as I know) reject the `REQUIRED` combination at startup; earlier ones accept it silently.

**Why pushes are lost for good.** The event exists only in memory. If the pod dies after commit and before the listener runs, or the listener throws (exceptions in after-commit callbacks are typically logged, not propagated — the transaction is already committed), the change is in the database and no one is ever told. This is the dual-write problem from topic 01 (K1) with an in-process bus in the middle. Also, if the publishing code runs with no active transaction, the listener is skipped entirely unless `fallbackExecution = true`.

**Thread.** By default the listener runs synchronously on the thread that committed, before the service method returns to the controller. A broker that takes 2 s makes every edit take 2 s; a broker that hangs ties up request threads. Adding `@Async` fixes latency and makes loss more likely (queued work disappears on restart; default executor behaviour is topic 04).

**[Staff] Role left for in-process events:** best-effort, non-durable, same-process reactions where loss is acceptable — evicting a local cache entry, incrementing a metric, nudging a locally connected socket slightly sooner than the durable path would. Anything another system or another user depends on goes through the change log written in the transaction. A useful rule for reviews: if losing the event would require a repair job, it must not be an application event.

### Database, transactions, and Kafka

#### K1. Field-level concurrency policy

| Operation | Rule | SQL |
|---|---|---|
| Set due date (scalar) | Last writer wins on that column | `UPDATE task SET due_on = :v, version = version + 1 WHERE task_id = :id AND deleted_at IS NULL` |
| Toggle complete | Make it a **set**, not a toggle; idempotent; no change means no event | `UPDATE task SET completed = true, completed_at = now(), version = version + 1 WHERE task_id = :id AND completed = false` (zero rows: already complete, return `applied: false`) |
| Add a tag | Set semantics; adds and removes of different tags commute | `INSERT INTO task_tag (task_id, tag_id) VALUES (:t, :g) ON CONFLICT DO NOTHING`; removal is a `DELETE` |
| Edit description | Compare-and-set on its own revision; the loser gets the current text and merges | `UPDATE task SET description = :v, description_rev = description_rev + 1, version = version + 1 WHERE task_id = :id AND description_rev = :base` |
| Delete while another edits | Soft delete wins; later edits see zero rows and report "task deleted"; undo of the delete clears the tombstone | `UPDATE task SET deleted_at = now(), version = version + 1 WHERE task_id = :id AND deleted_at IS NULL` |

Principles: single-statement updates so the database's row lock does the serialization; no precondition unless overwriting would destroy user work; set-valued fields are modelled as rows, never as an array that is read, modified and rewritten; "toggle" commands are a bug because a retry or a concurrent click inverts the result.

All of these run at `READ COMMITTED`. The conditional updates are safe there for the reason given in topic 01 (J4): a blocked `UPDATE` re-evaluates its `WHERE` clause against the newly committed row.

#### K2. Fractional-index race

**What happens.** The list has A (rank `B`) and C (rank `D`). Two requests each read those neighbours and compute the same midpoint, `C`. Without protection both tasks now have rank `C`. Clients that sort by rank alone show the two tasks in whatever order their sort left them, which can differ between clients and between reloads. The next insert "between" them has no gap to use.

**Defences:**
1. **The guarantee: a unique index on `(project_id, section_id, rank)`.** The second writer gets a unique violation; its transaction rolls back (in PostgreSQL a failed statement aborts the transaction, so the retry must be a new transaction); the retry re-reads neighbours, now including the first writer's row, and computes a different midpoint.
2. **Optimization: serialize per project.** In this design the project counter lock (taken first in every write transaction) already means only one transaction at a time reads neighbours and writes a rank in a project, so collisions do not occur in the default path. The unique index remains as the backstop and is the only guard for projects on the downstream-sequencer path (A7).
3. **Optimization: randomize.** Choose a random point in the gap instead of the exact midpoint, so that concurrent inserts rarely collide. It reduces retries; it guarantees nothing.
4. **Presentation tie-break:** clients sort by `(rank, task_id)`, so even a transient duplicate renders identically everywhere.

**Why the client sends intent.** A client-computed rank is based on that client's possibly stale view: the neighbours may have moved, or another task may already be in the gap. "After task X" is resolved by the server against committed state. If X itself moved to another section meanwhile, the server answers 409 and the client re-resolves (or the server applies a documented fallback such as end of section). It also keeps the rank format private to the server, so it can be rebalanced or changed.

**Collation.** Ranks must compare byte by byte. Under a locale-aware default collation, upper and lower case letters and digits are not ordered as in ASCII (and comparisons may ignore case or punctuation at the first pass), so the database's `ORDER BY` and unique-gap logic disagree with the Java code that generated the keys. Declare the column `COLLATE "C"` in PostgreSQL (a binary collation in MySQL), and make sure the Java alphabet is in ascending byte order.

#### K3. Rank growth and alternatives

**Growth.** Inserting repeatedly at the same end or into the same gap consumes key space there. With 62 symbols, always-prepend lengthens the key by one character roughly every five to six inserts (each insert halves the remaining gap; log2 62 is about 6). A thousand prepends give a key of roughly 170 characters. It matters when keys bloat the index (it is the leading index for project reads), exceed the column length, or slow comparisons. Mid-list inserts in varied places grow far more slowly.

**Rebalancing.** A background job picks sections whose maximum rank length exceeds a threshold (say 32), and under the project counter lock rewrites that section's ranks as evenly spaced short keys in the existing order, in one transaction. Uniqueness is checked per statement, so a single `UPDATE ... FROM (VALUES ...)` assigning all new ranks at once does not trip over intermediate states. Clients get **one** event, `SECTION_RERANKED`, containing the task-id-to-rank map (or just an instruction to refetch that section), not one event per task. Order does not change, so users see nothing.

**Alternatives:**

| Scheme | Move cost | Problems |
|---|---|---|
| Dense integers, shift on insert | O(n) rows updated | Every move locks and rewrites a range; concurrent moves deadlock or serialize badly; n change events |
| Gapped integers (1000, 2000, ...) | Usually 1 row | Same idea as fractional ranks with a hard floor: after about 10 inserts into one gap you must renumber |
| Floating-point midpoints | 1 row | A double has 52 bits of mantissa: about 50 inserts into the same gap and the midpoint equals a neighbour. Silent duplicates unless guarded |
| Linked list (`prev_id` / `next_id`) | 3 rows | Ordered read needs pointer chasing or a recursive query; no `ORDER BY`; concurrent edits can corrupt the chain |
| Fractional strings (chosen) | 1 row | Key growth, handled by occasional rebalancing; requires binary collation |

#### K4. Per-project counter contention

**Throughput ceiling.** The counter row's lock is taken at the start of the transaction and released at commit. Writes to one project therefore run one at a time, and the ceiling is 1 / (transaction duration): with 3–5 ms transactions, about 200–300 writes per second per project. A normal project is far below that. The failure mode is not gradual: once arrivals approach the ceiling, lock waits grow, `lock_timeout` (500 ms) starts firing and edits fail. Anything that lengthens the transaction lowers the ceiling for everyone in the project — a remote call inside it, a large bulk chunk, a slow commit due to synchronous replication. Hence small chunks for bulk jobs and nothing but SQL inside the transaction.

Watch: lock wait time on `project_sync`, `lock_timeout` errors by project, and the top projects by write rate.

**Deadlock with multi-homed tasks.** Transaction 1 edits a task in P1 and P2 and takes the counters in the order P1, P2. Transaction 2, a bulk job, happens to take P2 then P1. Each holds one and waits for the other; PostgreSQL detects the cycle after `deadlock_timeout` (1 s by default) and aborts one with SQLSTATE `40P01`. The rule is the one from topic 03: **every transaction acquires counters in ascending `project_id`**, before any other row. A single statement such as `UPDATE ... WHERE project_id = ANY(...)` does not guarantee a lock order, which is why section 4.1 loops over sorted ids. The retry on `CannotAcquireLockException` remains as a backstop.

**Side effect on K2.** Because the counter lock is taken before neighbours are read, at most one transaction per project is computing a rank at a time, and its `READ COMMITTED` reads (which start after the lock is granted) see everything committed by the previous holder. The lock is in effect a per-project mutex that also makes `seq` order equal commit order, which is what makes the snapshot argument in A6 work.

#### K5. Out-of-order, duplicated or missing at the client

1. **HTTP response versus socket echo.** The client's own command response and the socket event for the same change race; either can arrive first, as can another user's event with a higher sequence.
2. **Reconnect to a different gateway.** Events in flight on the old connection are lost; the new gateway starts wherever its stream is.
3. **Subscription registration lag.** The gateway registers for project P slightly after the client subscribes; events dispatched in between never reach that gateway (missing).
4. **Dispatcher redelivery.** After a consumer rebalance or restart, the dispatcher re-reads from its last committed offset and sends events the client already has (duplicates, and apparently "old" events after newer ones).
5. **Parallelism inside a dispatcher or gateway** that is not keyed by project (a shared worker pool for outbound writes).
6. **Slow-socket handling.** A gateway that drops queued messages for a slow client (the right thing for the gateway's memory) creates a gap.
7. **Mobile backgrounding.** The OS suspends the app; the socket silently dies; minutes of events are missing.
8. **Multi-homed tasks.** A task change produces events in two project streams. Their relative order across projects is undefined, so the client may see the task at version 42 from P2 before version 41 from P1.
9. **Upstream reordering** of the kinds listed in topic 01 (K3): partition count changes, retry topics, CDC restarts.

The design consequence: delivery over the socket is treated as unordered, lossy and duplicating. Per-project `seq` restores order and detects loss within a project; `taskVersion` resolves the cross-project case in item 8.

#### K6. Client sync protocol

State per open project: `lastSeq`, a small buffer of early events, and per task the `version` last applied. State per client: the set of `opId`s still pending.

On an event with sequence `n` (last applied `m`):

| Case | Action |
|---|---|
| `n <= m` | Duplicate or replay. Drop |
| `n == m + 1` | Apply (below); set `lastSeq = n`; then drain the buffer while it continues the sequence |
| `n > m + 1` | Gap. Buffer the event. Start a short timer (about 1 s, in case the missing event is merely late). If the gap is still open, call `GET /changes?after=m`, apply the result in order, then drain the buffer |

Applying one event:
1. If `event.opId` is in the pending set, it is **our own echo**: remove it from the set and do not re-apply the field (the optimistic state already has it) — but do take the authoritative values the server chose, such as `rank` and `taskVersion`.
2. Otherwise apply the patch only if `event.taskVersion` is greater than the local version for that task (this is what makes multi-homed and replayed events safe); then record the new version.
3. While a local optimistic edit to the same field is still pending, keep showing the local value; when the echo arrives, server order decides. If the command is rejected (409), roll the optimistic edit back to the server value.

Staleness detection without traffic: gateways send a periodic heartbeat per subscribed project containing `latestSeq`. A client whose `lastSeq` is behind and has received nothing triggers catch-up; a client that misses heartbeats assumes the socket is dead and reconnects with jittered backoff, polling the catch-up endpoint meanwhile.

**Giving up and reloading** when: the catch-up endpoint answers 410 (the requested range is past retention); the gap is larger than a threshold where replay costs more than a snapshot (for example more than a few thousand changes); or the server sends an explicit `RESYNC` event (after a rerank, a restore, or a bulk change too large to describe). Reload uses the handoff from A6.

#### K7. Bulk edits and the feed

**Uncoalesced impact.** 20,000 events for one project: every viewer's client parses and applies 20,000 patches (seconds of jank); with 50 viewers the gateways write a million messages; slow sockets overflow their buffers, get dropped, and then all hit the catch-up endpoint for a 20,000-row range at once; the project's sequence is consumed in a burst, and anyone who was offline for an hour now has a large replay.

**Coalescing without breaking gap detection.** Each bulk chunk takes **one** sequence number and writes **one** `BULK_PATCHED` change: a list of up to 500 task ids, the field and the new value (plus per-task versions if clients need them; a single "version at least" marker is enough when the bulk statement bumps every task). Twenty thousand tasks become 40 events. The sequence is still gap-free and every event is still applied exactly once in order; an event simply describes more than one task. For bulk moves, the event carries the id-to-rank map for the chunk. For changes too large or irregular to describe (CSV import of 50,000 tasks, section rerank), emit a single `RESYNC` scoped to a section or the project: clients refetch that scope when they next display it.

Also: rate-limit bulk jobs per workspace, and have clients batch rendering of bulk events.

**[Staff] Retention and catch-up cost.**
- **Retention:** keep the change log hot for about 30 days (3 TB), in weekly partitions dropped whole (no vacuum debt, as with the outbox in topic 01). Older history that the product needs (activity feed, audit) is a different, compacted store fed from Kafka, not the sync log.
- **Bounding catch-up:** the endpoint is paginated by `(project_id, seq)`, which is the primary key prefix, so a page is one index range scan. Cap the replay: if `latestSeq - after` exceeds a threshold, answer 410 immediately rather than serving tens of thousands of changes that cost more than a snapshot. Because catch-up traffic spikes after outages, protect it with its own concurrency limit so it cannot starve command handling.
- **Compaction on read (optional):** for long ranges the server may collapse multiple patches to the same task field into the last one before responding; correctness is unchanged because patches are state-setting.
- **The six-week-old mobile client:** its `after` is older than retention, so it receives 410 and performs a snapshot resync. Its **offline command queue** is the delicate part: queued commands are still intents, so they are replayed after the resync and judged by current state — a field set applies as last-writer-wins (arguably surprising after six weeks, so the client should confirm with the user for old queues), a description edit with a stale `baseRev` gets 409 and a merge prompt, edits to deleted tasks are rejected, and moves anchored to tasks that no longer exist fall back to end of section. Idempotency records are long gone after six weeks, so replays of commands that had in fact reached the server before the client went offline are not deduplicated by `applied_op`; state-setting commands make that harmless, which is one more reason commands set values rather than toggle or increment them.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Thousands of tiny queries per project load | Lazy collections and eager `@ManyToOne` serialized entity by entity; open-in-view hides it | DTO read model with a fixed number of `= ANY(ids)` queries; open-in-view off; query-count assertions in CI |
| One query, huge result, or OOM with `Pageable` | Multiple collection `JOIN FETCH` (Cartesian product); in-memory pagination | One query per collection; keyset pagination on the parent; fail on pagination over collection fetch |
| Edits to different fields overwrite each other | Hibernate full-column `UPDATE` after read-modify-write | Field-scoped commands with single-statement updates; compare-and-set only where needed |
| Bulk edit gets slower and heavier as it runs | Auto-flush dirty-checks an ever-growing persistence context; snapshots double memory; one long transaction | Async job, 500-row chunks, set-based SQL, explicit version bump, checkpoint per chunk |
| Inserts not batched despite `batch_size` | `IDENTITY` id generation | Sequence or application-generated ids; `order_inserts`; `reWriteBatchedInserts` |
| After-commit listener's write never appears; pushes lost | `REQUIRED` joins a finished transaction; in-memory event is a dual write | `REQUIRES_NEW` for listener writes; durable change log in the transaction for anything that matters |
| Two tasks at the same position; clients disagree on order | Same midpoint computed concurrently | Unique index on `(project, section, rank)` plus retry; server resolves "after X"; binary collation |
| Clients miss or misorder changes | Socket delivery is lossy and unordered | Gap-free per-project `seq`, `taskVersion` guard, catch-up endpoint, resync fallback |
| "Caught up" clients missing an event | Sequence from an id generator that is not commit-ordered | Counter row in the write transaction (or a downstream sequencer) |
| Deadlocks between edits and bulk jobs | Project counters taken in different orders | Always ascending `project_id`, before any other row |
| Viewers freeze during a bulk edit | One event per task | One coalesced event per chunk, or a scoped `RESYNC` |
