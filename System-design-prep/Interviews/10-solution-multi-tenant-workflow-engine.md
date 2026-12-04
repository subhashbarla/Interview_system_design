# 10 — Solution: Multi-Tenant Issue Tracker with Configurable Workflows (Atlassian)

Staff-level reference guide for `10-problem-multi-tenant-workflow-engine.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Tenants share a schema (`tenant_id` leads every key and every index) on logical shards grouped into **cells**; giant tenants get a dedicated shard. A tenant directory maps hostname to tenant to shard. Tenant identity is established once at the edge, is **fail-closed** everywhere (no tenant, no query), and is enforced a second time by row-level security. Performance isolation comes from two bulkheads: a per-tenant concurrency limit (semaphores, not thread pools) and separate connection pools per workload class (interactive, search, bulk). Workflows are data: an immutable, versioned definition interpreted by one engine, with the transition decided by a single conditional `UPDATE`. Ad-hoc queries are parsed into a Specification tree that is compiled to SQL or to a search-engine query, with the tenant predicate added by the repository, never by the parser. Bulk work is an asynchronous, chunked, paced job whose events travel on a separate Kafka lane so one tenant's import cannot make everyone else's search stale.

Modes owned by other topics are referenced, not re-taught: outbox/CDC and optimistic locking (01), idempotency keys (02), lock waits and pool timeouts (03), hot keys (03, 07), memory-leak diagnosis and Resilience4j basics (06), online shard moves (31).

---

## 1. High-level design

```
   acme.tracker.example        megacorp.tracker.example
            \                        /
             v                      v
   +------------------------------------------+        +---------------------+
   | Edge / API gateway                       |<------>| Tenant directory    |
   | hostname -> tenant -> cell; global       | cached | tenant, shard, cell,|
   | per-tenant rate limit (token bucket)     |        | tier, region, state |
   +--------------------+---------------------+        +---------------------+
                        | routed to the tenant's cell
                        v
   +-------------------- CELL (1 of 10) --------------------------------------+
   |                                                                          |
   |  Issue Service pods (stateless, Spring Boot, Java 21)                    |
   |   TenantFilter -> TenantBulkhead -> Workflow engine / Query service      |
   |   pools per workload class:  interactive | search | bulk                 |
   |        |                 |                  |                            |
   |        v                 v                  v                            |
   |   PgBouncer         PgBouncer            PgBouncer                       |
   |        |                 |                  |                            |
   |        v                 v                  v                            |
   |  +-----------+     +-----------+     (same primaries,                    |
   |  | Postgres  |---->| replicas  |      low priority)                      |
   |  | primaries |     | (search   |                                         |
   |  | 4 clusters|     |  fast     |                                         |
   |  | per cell, |     |  path)    |                                         |
   |  | RLS on    |     +-----------+                                         |
   |  +-----+-----+                                                           |
   |        | outbox -> CDC (see 01)                                          |
   +--------|-----------------------------------------------------------------+
            v
   +---------------------------+     +---------------------------+
   | Kafka: issue.events       |     | Kafka: issue.events.bulk  |
   | (interactive lane)        |     | (bulk lane, paced)        |
   +------+----------+---------+     +-------------+-------------+
          |          |                             |
          v          v                             v
   Search indexer  Automation,            Search indexer (bulk group,
   (OpenSearch,    webhooks,              separate capacity)
   routing =       notifications
   tenant_id)

   Bulk job workers (per cell): claim chunks from bulk_job, at most one chunk
   in flight per tenant, paced by replica lag.
```

### Write flow (a transition)

1. The edge resolves the hostname to a tenant, applies the tenant's global rate limit, and routes to the tenant's cell.
2. `TenantFilter` sets the tenant context (cleared in `finally`). `TenantBulkhead` takes a permit for (tenant, INTERACTIVE) or rejects with 429.
3. One transaction on the tenant's shard: bind `app.tenant_id` for row-level security; read the issue together with its workflow pointer; fetch the immutable workflow definition for that version from the local cache; evaluate conditions and validators; apply post-functions to an in-memory mutation; run **one conditional `UPDATE`** (version and workflow version must still match); insert changelog and outbox rows.
4. Commit, release the permit, respond. CDC publishes to `issue.events`.

### Read flows

- **Issue by key, boards, "my open issues":** PostgreSQL primary or replica through tenant-leading composite indexes; p99 in single-digit milliseconds at any tenant size.
- **Ad-hoc search:** the query string is parsed to a Specification. If it only uses fields covered by the fast-path indexes it is compiled to SQL and run on a replica through the **search** pool; otherwise it is compiled to an OpenSearch query with `routing = tenant_id` and a mandatory tenant filter. Results are ids; rows are hydrated from PostgreSQL so permissions and fresh field values come from the system of record.

---

## 2. Low-level design

### API contracts

```
GET  /rest/v1/issues/{key}                       -> 200 { id, key, statusId, version, fields{...} }
GET  /rest/v1/issues/{key}/transitions           -> 200 [ { id, name, toStatus, requiredFields[] } ]

POST /rest/v1/issues/{key}/transitions
Body: { "transitionId": 31, "expectedVersion": 12, "fields": { "resolution": "Fixed" } }
200:  { "key": "PAY-1234", "statusId": 10004, "version": 13 }
403:  { "code": "CONDITION_FAILED", "condition": "user_in_role" }
409:  { "code": "STALE", "currentVersion": 13, "currentStatusId": 10004 }   # lost a race; refresh
422:  { "code": "VALIDATION_FAILED", "violations": [ { "field": "resolution", "rule": "required" } ] }
429:  { "code": "TENANT_BUSY", "class": "INTERACTIVE" }   + Retry-After

POST /rest/v1/search
Body: { "query": "project = PAY AND \"Team\" = Ledger ORDER BY updated DESC",
        "limit": 50, "cursor": "<opaque>" }
200:  { "issues": [...], "nextCursor": "<opaque>", "approximateTotal": 18400 }
400:  { "code": "QUERY_TOO_COMPLEX" }      408/504: { "code": "QUERY_TIMEOUT" }

POST /rest/v1/bulk/transitions            (Idempotency-Key header; see 02)
Body: { "query": "...", "transitionId": 31, "fields": {...} }
202:  { "jobId": "b_7f3", "status": "QUEUED", "total": 200000 }
GET  /rest/v1/bulk/{jobId}  -> { "status": "RUNNING", "done": 61000, "failed": 212, "total": 200000 }
POST /rest/v1/bulk/{jobId}/cancel
```

### Schemas (PostgreSQL, shared schema, per logical shard)

```sql
CREATE TABLE project (
    tenant_id          BIGINT NOT NULL,
    project_id         BIGINT NOT NULL,
    project_key        VARCHAR(16) NOT NULL,
    next_issue_number  INT    NOT NULL DEFAULT 1,
    PRIMARY KEY (tenant_id, project_id),
    UNIQUE (tenant_id, project_key)
);

CREATE TABLE issue (
    tenant_id      BIGINT      NOT NULL,
    issue_id       BIGINT      NOT NULL,           -- globally unique, shard bits embedded
    project_id     BIGINT      NOT NULL,
    issue_number   INT         NOT NULL,
    issue_type_id  BIGINT      NOT NULL,
    status_id      BIGINT      NOT NULL,
    assignee_id    BIGINT,
    reporter_id    BIGINT      NOT NULL,
    priority       SMALLINT    NOT NULL,
    summary        TEXT        NOT NULL,
    custom_fields  JSONB       NOT NULL DEFAULT '{}',   -- { "cf_10021": "Ledger", ... }
    version        INT         NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL,
    resolved_at    TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, issue_id)
);

-- Open by key: PAY-1234
CREATE UNIQUE INDEX ux_issue_key        ON issue (tenant_id, project_id, issue_number);
-- Board / backlog: one project, grouped by status, newest first
CREATE INDEX ix_issue_board             ON issue (tenant_id, project_id, status_id, updated_at DESC, issue_id DESC);
-- "My open issues": partial, so resolved history (most rows) is not indexed
CREATE INDEX ix_issue_assignee_open     ON issue (tenant_id, assignee_id, updated_at DESC, issue_id DESC)
    WHERE resolved_at IS NULL;
-- Default cross-project list and keyset pagination
CREATE INDEX ix_issue_updated           ON issue (tenant_id, updated_at DESC, issue_id DESC);
-- Custom-field equality / containment. Field ids are globally unique, so the key itself is selective.
CREATE INDEX ix_issue_custom_gin        ON issue USING gin (custom_fields jsonb_path_ops);

ALTER TABLE issue ENABLE ROW LEVEL SECURITY;
ALTER TABLE issue FORCE  ROW LEVEL SECURITY;          -- applies to the table owner too
CREATE POLICY tenant_isolation ON issue
    USING      (tenant_id = current_setting('app.tenant_id')::bigint)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);

CREATE TABLE issue_changelog (
    tenant_id   BIGINT      NOT NULL,
    issue_id    BIGINT      NOT NULL,
    change_id   BIGINT      NOT NULL,
    changed_at  TIMESTAMPTZ NOT NULL,
    actor_id    BIGINT      NOT NULL,
    changes     JSONB       NOT NULL,
    PRIMARY KEY (tenant_id, issue_id, change_id, changed_at)
) PARTITION BY RANGE (changed_at);                    -- monthly; old partitions move to cheaper storage

-- Workflows: an immutable version table plus one mutable pointer.
CREATE TABLE workflow (
    tenant_id       BIGINT NOT NULL,
    workflow_id     BIGINT NOT NULL,
    name            TEXT   NOT NULL,
    active_version  INT    NOT NULL,
    PRIMARY KEY (tenant_id, workflow_id)
);
CREATE TABLE workflow_version (
    tenant_id     BIGINT NOT NULL,
    workflow_id   BIGINT NOT NULL,
    version       INT    NOT NULL,
    definition    JSONB  NOT NULL,                   -- statuses, transitions, rules, status_mapping
    published_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_id, version)
);
CREATE TABLE workflow_scheme (                        -- which workflow governs which issues
    tenant_id      BIGINT NOT NULL,
    project_id     BIGINT NOT NULL,
    issue_type_id  BIGINT NOT NULL,
    workflow_id    BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, project_id, issue_type_id)
);

CREATE TABLE bulk_job (
    tenant_id      BIGINT      NOT NULL,
    job_id         UUID        NOT NULL,
    type           VARCHAR(24) NOT NULL,
    spec           JSONB       NOT NULL,              -- frozen query, transition id, field values
    state          VARCHAR(16) NOT NULL,              -- QUEUED, RUNNING, CANCELLING, DONE, FAILED
    cursor_issue   BIGINT      NOT NULL DEFAULT 0,    -- keyset position: last issue_id processed
    total          INT, done INT NOT NULL DEFAULT 0, failed INT NOT NULL DEFAULT 0,
    last_served_at TIMESTAMPTZ NOT NULL DEFAULT 'epoch',
    PRIMARY KEY (tenant_id, job_id)
);
CREATE INDEX ix_bulk_job_runnable ON bulk_job (last_served_at) WHERE state IN ('QUEUED','RUNNING');
```

The tenant directory lives in its own small, globally replicated database: `tenant(tenant_id, hostname UNIQUE, cell, shard_id, tier, region, state, placement_epoch)`.

### Key classes: data-driven State

```java
/** Immutable, versioned, shared safely between threads. Built once from JSON, cached by (tenant, workflow, version). */
public record WorkflowDefinition(long workflowId, int version,
                                 Map<Long, StatusDef> statuses,
                                 Map<Long, List<TransitionDef>> outgoing,      // fromStatusId -> transitions
                                 Map<Long, Long> statusMapping) {               // removed status -> replacement (K6)

    /** An issue sitting in a removed status is treated as being in its replacement. */
    public long effectiveStatus(long storedStatusId) {
        return statusMapping.getOrDefault(storedStatusId, storedStatusId);
    }

    public Optional<TransitionDef> transition(long storedStatusId, long transitionId) {
        return outgoing.getOrDefault(effectiveStatus(storedStatusId), List.of()).stream()
                       .filter(t -> t.id() == transitionId).findFirst();
    }
}

public record TransitionDef(long id, String name, long toStatusId,
                            List<Condition> conditions,
                            List<Validator> validators,
                            List<PostFunction> postFunctions) {}

public interface Condition    { boolean allows(IssueSnapshot issue, Actor actor); }
public interface Validator    { Optional<Violation> validate(IssueSnapshot issue, Map<String, Object> input); }
/** Pure: changes fields on the pending mutation or records an event to emit. No I/O. */
public interface PostFunction { void apply(IssueMutation mutation, TransitionContext ctx); }

/** Factory: tenant configuration names a rule type from a closed catalogue; tenants never supply code. */
@Component
public class RuleFactory {
    private final Map<String, Function<JsonNode, Condition>> conditions = Map.of(
            "user_in_role",     cfg -> new UserInRoleCondition(cfg.get("roleId").asLong()),
            "only_assignee",    cfg -> new OnlyAssigneeCondition());
    private final Map<String, Function<JsonNode, Validator>> validators = Map.of(
            "field_required",   cfg -> new FieldRequiredValidator(cfg.get("field").asText()));
    private final Map<String, Function<JsonNode, PostFunction>> postFunctions = Map.of(
            "set_field",          cfg -> new SetFieldPostFunction(cfg.get("field").asText(), cfg.get("value")),
            "assign_to_reporter", cfg -> new AssignToReporterPostFunction(),
            "emit_event",         cfg -> new EmitEventPostFunction(cfg.get("eventType").asText()));

    public Condition condition(JsonNode rule) {
        var f = conditions.get(rule.get("type").asText());
        if (f == null) throw new UnknownRuleTypeException(rule.get("type").asText());   // reject at publish time
        return f.apply(rule.path("config"));
    }
    // validator(...), postFunction(...) follow the same shape
}
```

### Key classes: Specification

```java
/** The query as a value. No SQL, no tenant, no storage knowledge. */
public sealed interface IssueSpec permits FieldEq, FieldIn, CustomFieldEq, And, Or, Not {}
public record FieldEq(SystemField field, Object value)            implements IssueSpec {}
public record FieldIn(SystemField field, List<?> values)          implements IssueSpec {}
public record CustomFieldEq(long fieldId, Object value)           implements IssueSpec {}
public record And(List<IssueSpec> parts)                          implements IssueSpec {}
public record Or(List<IssueSpec> parts)                           implements IssueSpec {}
public record Not(IssueSpec inner)                                implements IssueSpec {}

/** One compiler per back end; the same tree can become SQL or a search-engine query. */
public interface SpecCompiler<T> { T compile(IssueSpec spec); }

@Component
public class SqlSpecCompiler implements SpecCompiler<Condition> {          // org.jooq.Condition
    private final ObjectMapper json;

    @Override
    public Condition compile(IssueSpec spec) {
        return switch (spec) {
            case FieldEq f       -> column(f.field()).eq(f.value());
            case FieldIn f       -> column(f.field()).in(f.values());
            case CustomFieldEq c -> DSL.condition("custom_fields @> ?::jsonb",                  // bound, never concatenated
                                                  write(Map.of("cf_" + c.fieldId(), c.value())));
            case And a           -> DSL.and(a.parts().stream().map(this::compile).toList());
            case Or o            -> DSL.or(o.parts().stream().map(this::compile).toList());
            case Not n           -> DSL.not(compile(n.inner()));
        };
    }

    private Field<Object> column(SystemField f) { return DSL.field(DSL.name(f.columnName())); }   // enum -> fixed column
    private String write(Object o) {
        try { return json.writeValueAsString(o); } catch (JsonProcessingException e) { throw new IllegalArgumentException(e); }
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Tenancy model | Shared schema, `tenant_id` leading every key, logical shards in cells; dedicated shard for giants | 250,000 tenants at sane cost; one migration per shard, not per tenant | **Database per tenant:** 250,000 databases to patch, back up, and connect to. **Schema per tenant:** about 12 million relations, catalog bloat, migrations take days (A1). Both are excellent for 50 enterprise tenants and wrong for a long tail |
| System of record | PostgreSQL | Transactions across issue, changelog, outbox; row-level security; JSONB + GIN for tenant-defined fields | **DynamoDB/Cassandra:** per-tenant partitioning is natural, but ad-hoc filters and sorting need secondary structures you would rebuild by hand. **MongoDB:** flexible fields; weaker fit for the transactional transition and cross-document constraints at the time most such systems were built; viable today, say so |
| Ad-hoc search | OpenSearch with `routing = tenant_id`; dedicated index for giants; PostgreSQL fast path for indexed shapes | Text search, arbitrary field combinations, sorting on custom fields | **PostgreSQL only:** cannot index every custom-field sort. **Index per tenant:** 250,000 indices exhaust cluster state and heap. **Search only:** stale by seconds; cannot be the source for a transition |
| Performance isolation | Per-tenant semaphores (Caffeine-bounded) + HikariCP pool per workload class + gateway token bucket | Bounded share of threads and connections per tenant; interactive protected from search and bulk | **Thread pool per tenant:** 250,000 pools. **Resilience4j registry keyed by tenant:** unbounded registry growth (J2). **Scaling out:** more pods are more connections to the same saturated database |
| Connection management | Cells + PgBouncer (transaction pooling) | Keeps server connections per cluster in the low hundreds | **Every pod to every cluster:** 240,000 connections (A3) |
| Data isolation | Fail-closed tenant context + mandatory repository predicate + row-level security | Two independent barriers against cross-tenant reads and writes | **Application predicate only:** one forgotten `WHERE` is a breach. **RLS only:** easy to bypass by accident (owner role, pooler session state) and harder to test |
| Workflow engine | Interpreted immutable definitions; closed rule catalogue via Factory | Tenants change behaviour without deployments; safe in a shared JVM | **Class per state (as in 01):** states are not known at compile time. **Embedded BPMN engine:** heavy runtime tables and its own job executor for what is a one-step synchronous transition. **Tenant scripts:** see J4 |
| Events | Kafka, key = `tenant_id:issue_id`, separate bulk lane | Per-issue ordering; fairness between interactive and bulk producers | **Key = tenant only:** giant tenants become hot partitions (K7). **One topic for everything:** imports starve interactive freshness |
| Bulk execution | Database-backed job table, chunked, at most one chunk per tenant in flight | Restartable, fair, observable; no long transactions | **Synchronous loop in the request:** timeouts, one giant transaction. **One Kafka message per issue up front:** floods the log before any pacing can apply |

---

## 4. Production code and configuration

### 4.1 Fail-closed tenant context and shard routing

```java
public record Tenant(long id, String clusterKey, int shardId, Tier tier) {}

public final class TenantContext {
    private static final ThreadLocal<Tenant> CURRENT = new ThreadLocal<>();

    /** Fail closed: code that needs a tenant and has none must not run. */
    public static Tenant require() {
        Tenant t = CURRENT.get();
        if (t == null) throw new MissingTenantException();
        return t;
    }

    /** The only way to set a tenant: scoped, always cleared, nesting a different tenant is a bug. */
    public static <T> T callAs(Tenant tenant, Supplier<T> work) {
        Tenant previous = CURRENT.get();
        if (previous != null && previous.id() != tenant.id())
            throw new IllegalStateException("Tenant switch inside a tenant scope");
        CURRENT.set(tenant);
        try { return work.get(); }
        finally { if (previous == null) CURRENT.remove(); else CURRENT.set(previous); }
    }
}

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
class TenantFilter extends OncePerRequestFilter {
    private final TenantDirectory directory;                    // local cache, see A2

    TenantFilter(TenantDirectory directory) { this.directory = directory; }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        Tenant tenant = directory.resolve(req.getServerName());  // throws -> 404, never a default tenant
        try {
            TenantContext.callAs(tenant, () -> {
                try { chain.doFilter(req, res); return null; }
                catch (IOException | ServletException e) { throw new FilterChainException(e); }
            });
        } catch (FilterChainException e) {
            if (e.getCause() instanceof IOException io) throw io;
            throw (ServletException) e.getCause();
        }
    }
}

/** One pool per (physical cluster, workload class). The key is read when the connection is acquired. */
class ShardRoutingDataSource extends AbstractRoutingDataSource {
    @Override
    protected Object determineCurrentLookupKey() {
        return TenantContext.require().clusterKey() + ":" + WorkloadContext.current();   // e.g. "pg-c3-02:SEARCH"
    }
}

/** Binds the tenant to the transaction for row-level security. Transaction-scoped, so safe behind PgBouncer. */
class TenantAwareTransactionManager extends JpaTransactionManager {
    @Override
    protected void doBegin(Object transaction, TransactionDefinition definition) {
        super.doBegin(transaction, definition);
        Connection c = DataSourceUtils.getConnection(getDataSource());      // the connection bound by doBegin
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
            ps.setString(1, Long.toString(TenantContext.require().id()));   // third arg true = SET LOCAL semantics
            ps.execute();
        } catch (SQLException e) {
            throw new CannotCreateTransactionException("Could not bind tenant to transaction", e);
        }
    }
}
```

Notes: `JpaTransactionManager` exposes the transaction's JDBC connection for its `DataSource` when the JPA dialect supports it (Hibernate's does); verify on your versions with an integration test that asserts a query without the binding returns zero rows. Any work outside a transaction on these tables then sees nothing, which is the desired failure.

### 4.2 Per-tenant bulkhead

```java
public enum WorkloadClass { INTERACTIVE, SEARCH, BULK }

@Component
public class TenantBulkhead {
    private record Key(long tenantId, WorkloadClass wc) {}

    /** Bounded: only tenants active on this pod in the last few minutes hold a semaphore. */
    private final Cache<Key, Semaphore> permits = Caffeine.newBuilder()
            .maximumSize(50_000)
            .expireAfterAccess(Duration.ofMinutes(10))
            .build();
    private final TenantLimits limits;                 // by tier and class, hot-reloadable; per-tenant overrides
    private final MeterRegistry meters;

    public TenantBulkhead(TenantLimits limits, MeterRegistry meters) { this.limits = limits; this.meters = meters; }

    public <T> T call(WorkloadClass wc, Supplier<T> work) {
        Tenant tenant = TenantContext.require();
        Semaphore s = permits.get(new Key(tenant.id(), wc),
                                  k -> new Semaphore(limits.maxConcurrent(tenant, wc)));
        boolean acquired;
        try {
            acquired = s.tryAcquire(limits.maxWait(wc).toMillis(), TimeUnit.MILLISECONDS);   // 50 ms interactive, 0 bulk
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            acquired = false;
        }
        if (!acquired) {
            meters.counter("tenant.bulkhead.rejected", "class", wc.name(), "tier", tenant.tier().name()).increment();
            TopTenants.record("rejected", tenant.id());                                      // bounded top-K, not a label
            throw new TenantBusyException(wc, limits.retryAfter(wc));                        // -> 429 + Retry-After
        }
        try {
            return WorkloadContext.callAs(wc, work);                                         // selects the pool in 4.1
        } finally {
            s.release();                                                                     // same object we acquired
        }
    }
}
```

The permit is taken **before** any connection is requested, so a throttled tenant waits (briefly) on its own semaphore and never in the shared HikariCP queue.

### 4.3 Datasource configuration: pools per workload class

```yaml
tracker:
  datasource:
    interactive:                       # primaries; issue views, edits, transitions
      maximum-pool-size: 12
      connection-timeout: 500          # ms; fail fast, never queue for 30 s (see 01 J1, 03)
      data-source-properties:
        options: "-c statement_timeout=2000 -c lock_timeout=500 -c idle_in_transaction_session_timeout=5000"
    search:                            # replicas; ad-hoc SQL fast path
      maximum-pool-size: 6
      connection-timeout: 300
      read-only: true
      data-source-properties:
        options: "-c statement_timeout=5000 -c plan_cache_mode=force_custom_plan"   # K3
    bulk:                              # primaries; chunked jobs only
      maximum-pool-size: 2
      connection-timeout: 2000
      data-source-properties:
        options: "-c statement_timeout=10000 -c lock_timeout=200"

  tenant-limits:                       # concurrent requests per tenant, per pod
    default:    { interactive: 4, search: 2, bulk: 1 }
    enterprise: { interactive: 6, search: 3, bulk: 1 }
```

(`tracker.*` is this application's own configuration namespace, bound to three `HikariDataSource` beans per cluster; the nested keys are HikariCP's standard properties. If connections go through PgBouncer, startup `options` must be permitted by the pooler or set per transaction with `SET LOCAL` instead.)

### 4.4 The transition: one conditional update decides

```java
@Service
public class WorkflowEngine {
    private final IssueRepository issues;
    private final WorkflowCache workflows;            // (tenant, workflowId, version) -> WorkflowDefinition
    private final ChangelogRepository changelog;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)
    public IssueView transition(long issueId, long transitionId, int expectedVersion,
                                Actor actor, Map<String, Object> input) {
        long tenantId = TenantContext.require().id();

        // One query: the issue plus the *current* workflow pointer (scheme -> workflow.active_version).
        IssueWithWorkflow row = issues.loadWithWorkflowPointer(tenantId, issueId)
                                      .orElseThrow(IssueNotFoundException::new);
        if (row.version() != expectedVersion) throw new StaleIssueException(row);            // 409

        WorkflowDefinition wf = workflows.get(tenantId, row.workflowId(), row.workflowVersion());
        TransitionDef tr = wf.transition(row.statusId(), transitionId)
                             .orElseThrow(() -> new IllegalTransitionException(row.statusId(), transitionId));

        IssueSnapshot snapshot = row.snapshot();
        for (Condition c : tr.conditions())
            if (!c.allows(snapshot, actor)) throw new ConditionFailedException(c);            // 403
        List<Violation> violations = tr.validators().stream()
                .flatMap(v -> v.validate(snapshot, input).stream()).toList();
        if (!violations.isEmpty()) throw new ValidationFailedException(violations);           // 422

        IssueMutation m = IssueMutation.from(snapshot, input).status(tr.toStatusId());
        TransitionContext ctx = new TransitionContext(actor, tr, wf);
        tr.postFunctions().forEach(pf -> pf.apply(m, ctx));                                   // in-memory only

        int updated = issues.applyTransition(tenantId, issueId, expectedVersion,
                                             row.statusId(), row.workflowId(), row.workflowVersion(), m);
        if (updated == 0) throw new StaleIssueException(row);                                 // lost a race: 409

        changelog.append(tenantId, issueId, actor, m.diff());
        outbox.save(OutboxRecord.issueTransitioned(tenantId, issueId, expectedVersion + 1, m, ctx.events()));
        return IssueView.of(m, expectedVersion + 1);
    }
}
```

```sql
-- IssueRepository.applyTransition
UPDATE issue i
   SET status_id = :toStatus, assignee_id = :assignee, custom_fields = :customFields::jsonb,
       resolved_at = :resolvedAt, updated_at = now(), version = i.version + 1
 WHERE i.tenant_id = :tenantId AND i.issue_id = :issueId
   AND i.version   = :expectedVersion                       -- another user got there first
   AND i.status_id = :fromStatus
   AND EXISTS (SELECT 1 FROM workflow w                     -- the workflow we validated against is still active
                WHERE w.tenant_id = :tenantId AND w.workflow_id = :workflowId
                  AND w.active_version = :workflowVersion);
```

### 4.5 Query service guard rails

```java
@Service
public class IssueQueryService {
    private static final int MAX_NODES = 200, MAX_IN_LIST = 1_000, MAX_LIMIT = 100;
    private final QueryParser parser;                 // text -> IssueSpec, resolves field names to ids per tenant
    private final SqlSpecCompiler sql;
    private final DSLContext db;
    private final TenantBulkhead bulkhead;

    public Page search(String query, int limit, Cursor cursor) {
        Tenant tenant = TenantContext.require();
        ParsedQuery q = parser.parse(tenant.id(), query);
        SpecLimits.check(q.spec(), MAX_NODES, MAX_IN_LIST);                 // 400 QUERY_TOO_COMPLEX
        int pageSize = Math.min(limit, MAX_LIMIT);

        return bulkhead.call(WorkloadClass.SEARCH, () -> {
            Condition where = DSL.field(DSL.name("tenant_id"), Long.class).eq(tenant.id())   // added here, always
                                 .and(sql.compile(q.spec()));
            if (cursor != null)                                                               // keyset, never OFFSET
                where = where.and(DSL.row(DSL.field(DSL.name("updated_at")), DSL.field(DSL.name("issue_id")))
                                     .lessThan(DSL.row(DSL.val(cursor.updatedAt()), DSL.val(cursor.issueId()))));
            List<Record> rows = db.select().from(DSL.table(DSL.name("issue")))
                                  .where(where)
                                  .orderBy(DSL.field(DSL.name("updated_at")).desc(), DSL.field(DSL.name("issue_id")).desc())
                                  .limit(pageSize + 1)
                                  .fetch();
            return Page.of(rows, pageSize);
        });
    }
}
```

The fast-path method is annotated `@Transactional(readOnly = true)` on a separate bean in the real code (omitted for brevity) so that the tenant binding from 4.1 applies and the statement timeout from the search pool bounds it.

### 4.6 Kafka lanes

```yaml
# Topics (created by infrastructure code)
#   issue.events        128 partitions, key = "<tenantId>:<issueId>"   interactive lane
#   issue.events.bulk    64 partitions, key = "<tenantId>:<issueId>"   bulk lane, producers are paced

spring:
  kafka:
    consumer:
      enable-auto-commit: false
      max-poll-records: 200
      properties:
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
        max.poll.interval.ms: 60000

indexer:
  lanes:
    interactive: { topic: issue.events,      group: search-indexer,      concurrency: 12 }
    bulk:        { topic: issue.events.bulk, group: search-indexer-bulk, concurrency: 3  }
```

(`indexer.*` is the application's own configuration; two listener containers are built from it. Rebalance and poll-loop tuning is covered in 01 K6.)

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Tenancy model

| Model | At 250,000 tenants | Isolation | Verdict |
|---|---|---|---|
| Database per tenant | 250,000 databases; at even 2 idle connections each that is 500,000 connections; backups, upgrades, and monitoring multiplied by 250,000 | Strongest; trivial per-tenant restore, residency, and deletion | Right for tens to hundreds of large tenants. Unaffordable for a long tail where the median tenant has 8,000 issues |
| Schema per tenant | 250,000 schemas x about 50 tables = 12.5 million tables, plus several times that in indexes. The system catalogs become the largest tables in the database; each backend's relation cache grows with every schema it touches; a schema migration is 250,000 DDL runs per release; `pg_dump` and upgrades crawl | Good logical isolation; per-tenant restore is feasible | Works to a few thousand tenants per database. Falls over well before 250,000 |
| Shared schema, `tenant_id` column | A few hundred logical shards on 40 clusters; one migration per shard; tables are large but indexes are tenant-leading | Isolation by discipline: every query must carry the tenant; noisy neighbours share buffers, WAL, and vacuum | **Chosen**, with compensations |

Compensations for the shared schema, each covered below: fail-closed tenant context plus row-level security for data isolation (J3, K4); per-tenant bulkheads and workload pools for performance isolation (J1, J2); cells to bound blast radius (A4).

**The giant tenant.** A hybrid, not a pure model: the tenant directory decides placement, so a tenant with 50 million issues is placed on a **dedicated logical shard** (its own cluster, or one shared with a few other giants). It still uses the same schema and code path, so there is one system to operate, but it gets its own buffers, its own planner statistics (K3), optional tenant-specific indexes (K2), its own search index, and a restore and residency story (A7). Promotion is an online tenant move (topic 31). State the rule: "small tenants are pooled, large tenants are siloed, and the directory makes the difference invisible to the application."

#### A2. Tenant directory

- **Where:** a small, globally replicated store (tens of megabytes: 250,000 rows) owned by a directory service. Atlassian has publicly described a dedicated tenant-context service playing this role; the principle is that tenant metadata is read on every request, changes rarely, and so must be served from memory.
- **Caching:** each pod and the edge hold a local cache (hostname -> tenant record) with a short refresh interval (for example 60 s) and **serve-stale-on-error**. With the full map in memory or in a sidecar, a directory outage stops only tenant creation and tenant moves; existing tenants keep working. Without it, the directory is a global single point of failure sitting in front of every request.
- **Negative results:** cache "no such tenant" briefly to absorb scans, but never substitute a default tenant.
- **Staleness after a move:** caches may point at the old shard for up to the refresh interval. Protect correctness at the destination of the request, not in the cache: each shard holds a small `tenant_placement(tenant_id, state, epoch)` row; the old shard's row is flipped to `MOVED` at cutover, and a request arriving there fails the placement check, forces a directory refresh, and is retried once. The placement epoch in the tenant record lets the service ignore older directory answers. The stale cache therefore costs one retry, never a write to the wrong shard.
- **Hot reload:** pushes (a change stream from the directory) shorten staleness; polling remains as the safety net.

#### A3. Connection explosion

300 pods x 40 clusters x 20 connections = **240,000** connections, 6,000 per cluster. PostgreSQL uses a process per connection; a primary is healthiest with active backends in the tens to low hundreds. Even idle, 6,000 backends cost memory and make snapshot-taking and lock management slower. And nearly all of them are idle: a pod is talking to only a few clusters at any instant.

Restructure in three steps:

1. **Cells.** Partition the fleet: 10 cells, each with 4 clusters and 30 pods; a tenant belongs to one cell and the edge routes by cell. Pod-to-cluster fan-out drops from 40 to 4.
2. **Right-size and split pools.** Per cluster per pod: interactive 12 + search 6 (to replicas) + bulk 2. Client connections to a primary: 30 pods x 14 = 420; to its replicas: 30 x 6 = 180.
3. **PgBouncer in transaction pooling mode** in front of each cluster multiplexes those 420 client connections onto roughly 60–100 server connections, because a connection is only pinned for the length of a transaction (milliseconds).

Fleet total falls from 240,000 server connections to a few thousand. Consequences to state: transaction pooling forbids session state (K4), and before PgBouncer 1.21 it did not support protocol-level prepared statements, so check the version against the driver's server-prepare settings. Lazy pools (`minimumIdle: 0` with an idle timeout) reduce idle connections further but do not change the worst case, so they are an optimisation and not the fix.

#### A4. Blast radius

Shared resources, from widest to narrowest, and who notices when a tenant misbehaves:

| Shared resource | Who is affected without controls | Control |
|---|---|---|
| Edge and gateway | Everyone | Per-tenant token bucket at the gateway |
| Pod threads and connection pools | All tenants in the cell (J1) | Per-tenant semaphore; pool per workload class |
| Database cluster (CPU, buffers, WAL, autovacuum, replica lag) | All tenants on that cluster | Statement timeouts; search on replicas; bulk pacing by replica lag; giants on dedicated shards |
| Search cluster | Tenants sharing those nodes | Routing by tenant; query timeouts and circuit breakers on memory; dedicated indices for giants |
| Kafka partitions and consumers | Tenants sharing a partition or a consumer group (K7) | Bulk lane; consumer fairness |

**Cells** cap the damage structurally: with 10 cells, the worst case of any uncontrolled interaction is 10% of tenants. Cells are also the unit of deployment (roll out to one cell first) and of capacity planning.

**Shuffle sharding** improves on fixed cells for stateless tiers: assign each tenant a pseudo-random subset of k workers out of n (say 4 of 30 pods, or 2 of 16 indexer partitions). Two tenants share their *entire* subset only rarely, so a tenant that poisons its own subset fully affects only the few tenants with the same combination, while everyone else loses at most part of their capacity and retries elsewhere. It suits pods and consumer partitions; it does not apply to the database, where a tenant's data lives in one place.

The honest answer to "which tenants notice" in this design: with the controls in place, a misbehaving tenant is throttled first by its own limits; residual contention is confined to its database cluster (about 2.5% of tenants) and its cell.

#### A5. Search architecture

Both, each for what it does well.

- **PostgreSQL fast path:** queries whose shape matches a composite index (by key, by project and status, by assignee, default sort) — the large majority of real traffic, driven by boards and saved filters. Consistent, cheap, and immune to index lag.
- **OpenSearch** for everything else: text search, arbitrary combinations of custom fields, sorting on custom fields. Tenants are isolated logically: shared indices per cell with `routing = tenant_id`, so a query touches one shard instead of all, plus a non-negotiable `tenant_id` filter added by the compiler's caller. Giants get a dedicated index (their own shard count, their own mapping budget). An index per tenant is rejected: hundreds of thousands of indices overwhelm cluster state. Custom fields are mapped into a bounded set of typed dynamic fields (or a flattened/nested key-value structure) because a tenant with 900 fields, times many tenants in one index, causes a **mapping explosion**.
- **Results are ids.** Rows are hydrated from PostgreSQL, which also drops ids of issues deleted or no longer visible since indexing.

**Create then search:** the issue is committed in PostgreSQL but reaches the index 0.5–2 s later (outbox, CDC, indexer, refresh interval). A board (fast path) shows it immediately; an ad-hoc search may not. Mitigations, cheapest first: the client merges its own just-written issues into the result when they match; the API returns an index "watermark" and the client retries once if the search is older than its last write; for single interactive writes the indexer can request `refresh=wait_for` — never for bulk, where forced refreshes destroy indexing throughput. Do not pretend it is consistent.

#### A6. Consistency versus availability

| Data | Choice | Anomaly accepted or prevented |
|---|---|---|
| Issue state and transitions | Consistent. A shard without a primary rejects writes; clients retry | Prevented: two users both "winning" a transition; a transition allowed by a workflow that no longer exists |
| Issue reads by key | Primary, or replica with read-your-writes protection (route a user to the primary for a few seconds after their own write, or compare replica LSN) | Prevented: a user's own edit appearing to vanish |
| Search | Available, bounded staleness (2 s target) | Accepted: a just-changed issue missing from, or lingering in, a result list; hydration fixes field values but not membership |
| Workflow definition in pods | Definitions are immutable per version and cached forever; only the **pointer** to the active version can be stale, and it is not cached at all — it is read with the issue (4.4) and re-checked in the `UPDATE` | Prevented: a transition validated against an old version being applied after a publish. Accepted: the transition **buttons** on an open screen may be up to one refresh old; clicking one then yields a 409 and a refresh |
| Tenant directory | Available, stale by up to a minute | Accepted: one retry after a tenant move (A2) |

The pattern to say out loud: cache immutable things freely; for mutable pointers, either read them transactionally or make the write conditional on them.

#### A7. [Staff] Residency and restore

**Residency.** The directory already carries `region`; an EU tenant is placed in an EU cell and the edge routes its hostname there. That is the easy half. The stores people forget:

- Search indices and their snapshots.
- Kafka topics, including any cross-region mirroring, and dead-letter topics.
- Replicas and **backups** (object storage bucket region), plus WAL archives.
- Caches, attachments and their CDN origin, export files generated by bulk jobs.
- Logs, traces, and metrics containing issue text or user identifiers; analytics pipelines and data warehouses; support tooling that copies data for debugging.
- Global services: identity/user profiles, the tenant directory itself (hold only routing metadata there), email and notification providers, third-party webhooks the tenant configured (their choice, but document it).

A cell per region turns residency into a placement decision. The shared schema neither helps nor hurts, provided no global store holds tenant content.

**Per-tenant point-in-time restore.** This is what the shared schema makes hard. Physical backups and WAL are per cluster; restoring them rewinds every tenant on the shard. The workable procedure:

1. Restore the shard's backup to a **side instance** and replay WAL to the requested time.
2. Extract the tenant's rows (`WHERE tenant_id = X`) from every tenant-scoped table.
3. Load them into the live shard as a *new restore operation*, not an overwrite: either into a staging tenant for the customer to inspect, or as a guided merge that reverts the issues touched by the bad bulk job (the changelog and `bulk_job` id identify them).
4. Re-emit events so the search index and downstream consumers converge.

Cheaper for the specific "bad bulk edit" case: because every change writes a changelog entry tagged with the bulk job id, implement **undo of a bulk job** as another bulk job that applies inverse changes. That covers most real requests without touching backups.

For giants on a dedicated shard, cluster-level point-in-time restore *is* per-tenant restore. This asymmetry is a legitimate reason to silo a customer, and a fair thing to price.

### Java, Spring Boot, and concurrency

#### J1. Noisy neighbour incident

**Causal chain.**
- 600 requests in flight across 30 pods is about 20 per pod — exactly the pool size — each holding a connection for about 3 s. `megacorp`'s script refills every slot as it frees, so each pod's pool is permanently full.
- Normal traffic on a pod, say 300 req/s at 10 ms, needs about 3 connections. It now needs to win one of 20 slots that turn over at 20 / 3 = about 7 per second, in competition with `megacorp`'s own waiting requests. Almost every request waits in `getConnection()` until `connectionTimeout`.
- Waiting requests each hold a Tomcat thread. At 300 req/s, 200 threads are consumed in under a second. Health checks sharing that pool fail; pods restart; the remaining pods take more load.
- Independently, 600 concurrent 3-second scans are running on one cluster. With far more active backends than cores, every query on that cluster slows down, including the fast ones. So even a pod with a free connection sees slow queries.
- Tenants on other clusters in the cell are affected only if they share the pods' thread pool (they do); tenants in other cells are not.

**Is it one tenant?** Database-wide signals look bad either way, so slice by tenant:
- `pg_stat_activity` grouped by the tenant id carried in `application_name` or a query comment: 600 of 620 active sessions belong to one tenant.
- Connection **hold time** by workload class: search p99 is seconds, interactive is milliseconds when it gets a connection at all.
- Share of pool-seconds per tenant: one tenant at 95%.
- `hikaricp_connections_pending` high while per-query latency for point lookups is only moderately elevated.

**The metric trap:** a `tenant` label with 250,000 values multiplies every time series and takes down the metrics system. Label by **tier and workload class**, and track individual tenants with a bounded top-K structure (a space-saving sketch, or sampled structured logs aggregated on demand) that reports "top 20 tenants by connection-seconds".

**Immediate mitigation:** set an override in `TenantLimits` for that tenant (search concurrency 1 per pod) or block the offending saved filter; cancel its running queries with `pg_cancel_backend`. Hot-reloadable per-tenant overrides are the tool you want to exist *before* the incident.

**Permanent design:**
1. Per-tenant concurrency limit ahead of the pool (4.2): the tenant queues against itself.
2. Pool per workload class (4.3): search has 6 connections on replicas and cannot touch the 12 interactive ones.
3. Statement timeout on the search pool, so a pathological query is cut off at 5 s instead of occupying a slot indefinitely.
4. Fail-fast `connectionTimeout`, liveness on a separate port (01 J1).
5. Route arbitrary custom-field queries to the search tier and fix the plan problem (K3).
6. Gateway rate limit per tenant for sustained abuse.

Scaling out pods makes it worse: more pods means more connections aimed at the same saturated cluster.

#### J2. Bulkhead design

- **Why not a thread pool per tenant:** 250,000 pools, each with threads, a queue, and metrics; a thread pool also adds a handoff and breaks thread-bound context (transactions, tenant context). Thread-pool bulkheads suit a handful of *dependencies*, not hundreds of thousands of *callers*. A **semaphore** bulkhead costs one small object and runs the work on the calling thread.
- **Resilience4j registry by tenant id:** registries retain every instance ever requested, along with its metrics binding. With tenant ids as names, the registry and the meter registry grow without bound: a slow memory leak and a metrics-cardinality explosion (diagnosis techniques in 06). You would have to remove instances yourself. A Caffeine cache of plain `Semaphore`s with size and idle expiry does the job with nothing to clean up. One caveat of eviction: if an entry is evicted while permits are out, a new semaphore may be created for the same tenant and the limit is briefly exceeded. Releases go to the object that was acquired, so nothing leaks; with expire-after-access of minutes and request times of milliseconds, the window is negligible.
- **What is limited:** concurrent in-flight requests per (tenant, workload class) per pod — a proxy for the share of threads and connections the tenant can hold. With an interactive pool of 12, a limit of 4 means a single tenant can hold at most a third of it.
- **Where:** after tenant resolution, **before** any connection is requested. If the limit sat behind the pool it would protect nothing.
- **What the caller gets:** HTTP 429 with `Retry-After` and a body naming the class. Interactive waits up to 50 ms for a permit before rejecting (absorbs bursts from one page load); bulk and search reject immediately. Never 503: that tells clients and load balancers the *service* is unhealthy.
- **Between classes:** per-tenant limits do nothing if 5,000 tenants each run one slow search. The pool per workload class is the second bulkhead: all search traffic combined is capped at 6 connections per pod and runs on replicas; bulk at 2. Interactive traffic is thereby guaranteed its pool regardless of how many tenants do something expensive.
- **Per pod is not enough for sustained abuse:** with 30 pods a tenant's ceiling is 30 x the per-pod limit. That is intentional for bursts (the limit protects each pod's resources, which is where exhaustion happens), but a tenant-wide **rate** needs global state: a token bucket in Redis at the gateway, sized by tier. The two are complementary: the gateway bounds how much arrives; the pod bounds what any tenant can hold.

#### J3. Tenant context

**Three ways a `ThreadLocal` leaks a tenant, and the rule that prevents each:**

1. **Not cleared.** The filter sets the tenant and an exception path skips the cleanup. The thread returns to the pool still carrying tenant A; the next request on it that does not set a tenant (an internal endpoint, a scheduled task, an error dispatch) runs as A. Rule: the tenant is only ever set through a scoped `callAs` that restores in `finally` (4.1).
2. **A default instead of a failure.** Code reads the context, finds nothing, and falls back to "tenant 0" or to the last value in some cache. Rule: **fail closed** — `require()` throws, the routing datasource throws, and row-level security returns nothing when the variable is unset.
3. **Shared objects that remember a tenant.** A singleton bean, a cached query result, or a cache key that omits the tenant id (`"project-list"` instead of `tenant:42:project-list`); or a response cached at a proxy without the host in the key. Rule: every cache key starts with the tenant id, enforced by a wrapper that builds keys, plus a test that runs each endpoint as two tenants and diffs.

Add the second barrier: row-level security (K4) means that even when the application layer gets it wrong, the database returns no rows.

**The nightly loop.** `AbstractRoutingDataSource` consults `determineCurrentLookupKey()` **when a connection is obtained**, and a transaction obtains its connection once (at begin, or at the first statement with delayed acquisition) and keeps it. The loop changes the `ThreadLocal`, but the transaction is already bound to the first tenant's cluster. All iterations run against that cluster: with a shared schema, tenant B's rows are written into a shard that does not own tenant B, where nothing will ever read them. It is also one enormous transaction. Fix: the loop sits outside any transaction; each iteration runs `TenantContext.callAs(tenant, () -> txTemplate.execute(...))`, so each tenant gets its own scope, connection, and short transaction. The `callAs` guard in 4.1 throws on a tenant switch inside a scope, turning this bug into a test failure.

**Other execution contexts:**
- **`@Async` / executors:** thread-locals do not follow the task. Install a `TaskDecorator` that captures the tenant at submission and wraps the task in `callAs`. A task with no tenant fails at `require()`.
- **Kafka listeners:** there is no request; the tenant comes from the record key or a header. Wrap each record's handling in `callAs` and never process a batch spanning tenants inside one scope.
- **Virtual threads:** each virtual thread has its own thread-locals, so the filter pattern still works per request, and there is no pooled thread to carry stale state. But child tasks forked from it do not inherit (unless `InheritableThreadLocal`, which copies and has its own costs). `ScopedValue` is the designed replacement: immutable, bounded to a lexical scope, inherited by structured-concurrency children. It was a preview API in JDK 21 and was finalised in a later release (JDK 25), so on 21 treat it as not yet available for production code.

#### J4. Workflow engine

**Data-driven State.** In topic 01 each state was a class because the lifecycle was fixed at compile time. Here the states are rows. The pattern survives, but the polymorphism moves from *classes* to *data interpreted by one engine*:

- `WorkflowDefinition` is the state machine as an immutable value (section 2): statuses, and for each status its outgoing transitions.
- "The current state object" is `(definition, issue.status_id)`. Asking the state what it accepts is a lookup: `definition.transition(statusId, transitionId)`.
- Behaviour that varied per state class now varies per transition as lists of small rule objects.

**Algorithm** (4.4): load the issue and the active workflow pointer; fetch the definition; find the transition from the current status or reject; run conditions (authorisation, 403); run validators (input, 422); apply post-functions to an in-memory mutation; one conditional `UPDATE`; changelog and outbox in the same transaction.

**Rules and the Factory.** Conditions, validators, and post-functions are three narrow interfaces. Tenant configuration stores `{ "type": "field_required", "config": {...} }`; `RuleFactory` maps the type name to an implementation from a **closed catalogue** and fails at *publish* time for unknown types or invalid configuration, so a broken workflow can never become active. Adding a capability is adding a class and a catalogue entry. Rule objects are stateless and built once per definition version, so evaluation allocates almost nothing.

**Post-functions with side effects.** A post-function that calls a webhook must not perform I/O in the transaction: it would hold a connection during a call to a tenant-controlled endpoint (01 J1), and the call cannot be rolled back if the update then loses its race. Post-functions are restricted to (a) changing fields on the pending mutation and (b) recording an event. The event leaves via the outbox, and a webhook delivery service does the call with retries (delivery mechanics in topic 17). "Fire and forget inside the transaction" is the wrong answer in both directions.

**[Staff] Tenant scripts.** Risks in a shared JVM: unbounded CPU (an infinite loop pins a platform thread; there is no safe way to kill a thread), unbounded memory, blocking I/O, reflection or class loading to escape, reading other tenants' data through shared objects, and non-determinism that makes transitions unreproducible. Requirements before agreeing:
- Prefer **no code**: a declarative expression language with a whitelisted function set, no loops, bounded evaluation steps, and static cost checks at publish.
- If real scripts are unavoidable, run them **out of process** in a sandbox (separate service with per-invocation CPU, memory, and wall-clock limits; no network; data passed in explicitly), called with a short timeout through a circuit breaker and a per-tenant bulkhead.
- Evaluate **before** the transaction opens, and pass only a snapshot.
- Decide the failure semantics up front: a script timeout fails the transition closed, with a clear error attributed to the tenant's configuration.
- Per-tenant metering so the cost is visible and billable.

#### J5. Specification pattern

**Representation.** The parser turns text into a tree of small immutable values (section 2): `And[FieldIn(STATUS, [10002, 10007]), CustomFieldEq(10021, "Ledger")]`. Names are resolved to ids during parsing, per tenant (`"Team"` -> custom field 10021; `"In Review"` -> status 10002), so the tree is unambiguous and unknown names fail early with a helpful error. The tree knows nothing about storage. A `SpecCompiler` per back end turns it into a jOOQ `Condition` or an OpenSearch query; a planner chooses the back end by inspecting the tree (only indexed system fields -> SQL fast path).

Why this is better than building SQL in the parser: each node is testable in isolation; the same query can be explained, costed, cached by structural hash, rewritten (flatten nested `And`, drop tautologies), and executed on two engines; and saved filters are stored as trees, so they survive field renames.

**Who adds the tenant predicate.** The query service, unconditionally, outside the compiled user condition: `tenant_id = :t AND (<user condition>)` (4.5). Not the parser and not the user-facing language — there is no syntax that can express or remove it, and the parenthesised conjunction means no `OR` in the user's query can widen it. Row-level security repeats the check in the database. The same rule holds for the search back end: the tenant filter and routing are added by the caller of the compiler.

**Injection.** Values are always bind parameters. Field names never reach SQL as text: system fields map through an enum to fixed column names, and custom fields become a JSON document passed as a bound parameter.

**Guard rails against expensive legal queries:**
- Structural limits at parse time: node count, nesting depth, `IN` list length.
- A hard page size and **keyset pagination**.
- Statement timeout on the search pool; search-engine query timeout and terminate-after limits.
- Per-tenant search concurrency (J2), so a tenant can run only a couple of expensive queries at once per pod.
- Approximate totals. An exact `COUNT(*)` over millions of matches costs more than the page itself; return an estimate or "10,000+".
- Leading-wildcard text search and sorting on unindexed custom fields go to the search tier or are rejected.
- Saved filters that repeatedly time out are flagged to the tenant's administrator.

**Page 500.** Not with `OFFSET 25000`: the database must produce and discard 25,000 rows on every request, and concurrent updates shift rows between pages. Use a keyset cursor: the client sends back the `(updated_at, issue_id)` of the last row and the query adds a row-value comparison that the `(tenant_id, updated_at DESC, issue_id DESC)` index satisfies directly. Cost is constant per page. Trade-off: no jumping to an arbitrary page number, which the UI must accept ("next", not "page 500"); the search engine equivalent is `search_after`.

#### J6. Workflow definition cache

**Size.** 250,000 tenants x 6 workflows = 1.5 million definitions. Parsed object graphs are larger than the JSON; at an average of 40 KB each that is about **60 GB** if every pod eventually sees every tenant in its cell. Even one cell (25,000 tenants, 150,000 definitions) is about 6 GB. The map never evicts, old versions are never removed, and after each deploy it refills as tenants become active: the sawtooth-until-OOM signature. (Heap-dump and dominator-tree diagnosis is in 06.)

**Replacement.**
- **Key:** `(tenantId, workflowId, version)`. A given key's value never changes, which removes invalidation as a problem: there is nothing to invalidate, only entries that stop being requested.
- **Bound by weight, not count,** since definitions range from 5 KB to 200 KB: Caffeine `maximumWeight` (for example 512 MB) with a weigher using the serialized size as a proxy, plus `expireAfterAccess` so superseded versions and idle tenants drain out.
- **Load once:** Caffeine's loading `get` runs one load per key under concurrency, so a publish does not cause 200 threads to parse the same 200 KB document.
- Cap definition size and rule count at publish time, so no single tenant can occupy a large fraction of the cache.

**Finding out about a publish.** Pods do not need to be told. The active version is a column on `workflow`, read in the same query as the issue on every transition (one extra indexed join on a tiny table). A new version simply produces a cache miss and a load. For read-only screens that cache the pointer for a few seconds, staleness is cosmetic.

**Correctness on a pod that has not found out.** Even reading the pointer in-transaction leaves a window at `READ COMMITTED` between the read and the update. The `EXISTS (... active_version = :workflowVersion)` clause in the `UPDATE` (4.4) closes it: if a publish committed in between, zero rows are updated and the user gets a 409 with fresh data. Evaluate against immutable data, and make the write conditional on the pointer you evaluated against.

#### J7. [Staff] Bulk operations

**API.** `POST /bulk/transitions` with an idempotency key returns 202 and a job id. The selection is frozen as a query spec plus a snapshot time, not a list of 200,000 ids in the request. Clients poll or subscribe for progress.

**Execution model.** A row in `bulk_job` is the durable state; stateless workers in the cell execute it.

- **Claiming fairly.** Workers pick the next runnable job with `ORDER BY last_served_at LIMIT 1 FOR UPDATE SKIP LOCKED`, process **one chunk**, update `last_served_at`, and release. That is round-robin across tenants: a tenant with ten jobs gets the same share as a tenant with one, and a 200,000-issue job cannot monopolise the workers. Because the claim holds the row lock only while a chunk runs, at most one chunk per job is in flight; a per-tenant guard (the BULK permit, limit 1) extends that to one chunk per tenant.
- **Chunking.** 500–1,000 issues per chunk, selected by keyset (`issue_id > cursor_issue ORDER BY issue_id LIMIT 500`) and committed in one short transaction together with the new cursor and counters. A crash loses at most one uncommitted chunk, which re-runs harmlessly because transitions are conditional.
- **Through the engine.** Every issue goes through `WorkflowEngine.transition`: the administrator's selection may span projects with different workflows; conditions and validators must still hold; changelog entries and events must be identical to manual transitions. A raw `UPDATE ... WHERE id IN (...)` bypasses all of that and corrupts the invariant that an issue's status is always reachable in its workflow.
- **Pacing.** Bulk has its own 2-connection pool, so it cannot starve interactive requests in the pod. At the database level, workers check replica lag and WAL rate before each chunk and back off when lag exceeds a threshold (for example 2 s), because replica staleness hurts every tenant's reads. The same tenant's interactive users are protected by the class separation: their requests use the interactive permit and pool.
- **Partial failure.** Per-issue outcomes: success, skipped (condition failed, already in target status), failed (validation). Failures are recorded in a `bulk_job_item_failure` table (only failures, not 200,000 success rows) and the job completes as "done with N failures", downloadable. One bad issue never rolls back a chunk: each issue's failure is caught and recorded, and only infrastructure errors abort the chunk for retry.
- **Cancellation.** Setting the state to `CANCELLING` is observed between chunks. Completed chunks stay applied; offer "undo" as an inverse bulk job driven by the changelog (A7).
- **Events.** Bulk transitions write outbox rows flagged `lane = bulk`, routed to `issue.events.bulk` (K7).
- **Limits.** Per-tenant caps on concurrent jobs and queued issues, with a clear 429. Estimated completion time is shown, so users do not resubmit.

### Database, transactions, and Kafka

#### K1. Core indexes and issue numbers

**Keys and indexes** (DDL in section 2). The rule: `tenant_id` leads everything, then equality columns, then the sort column, then a unique tiebreaker.

| Access path | Index | Why this order |
|---|---|---|
| Row by id | PK `(tenant_id, issue_id)` | Tenant-leading clusters a tenant's index entries together, keeps small tenants' lookups in a few hot pages, and lets row-level security's predicate be satisfied by the index |
| Open `PAY-1234` | Unique `(tenant_id, project_id, issue_number)` | Exact match; also enforces key uniqueness |
| Board | `(tenant_id, project_id, status_id, updated_at DESC, issue_id DESC)` | Equality on project and status, then rows arrive already sorted, so `LIMIT 50` reads 50 entries |
| My open issues | `(tenant_id, assignee_id, updated_at DESC, issue_id DESC) WHERE resolved_at IS NULL` | Partial: most issues are resolved, so the index holds only the working set and is cheap to maintain |
| Default list, keyset pagination | `(tenant_id, updated_at DESC, issue_id DESC)` | Supports the row-value cursor in J5 |

What to refuse: an index on `(status_id)` or `(updated_at)` without the tenant, which serves no tenant-scoped query and bloats writes; and "one index per filterable column", since every index is paid on each of 4,000 updates per second. Note that updating `updated_at` on every change means these indexes are touched on every write, so no heap-only (HOT) updates on this table; accept it, and keep the index count low for exactly that reason.

**Issue numbers under a parallel import.** Allocation is `UPDATE project SET next_issue_number = next_issue_number + 1 ... RETURNING` inside the create transaction. The row lock is held until that transaction commits, so all 32 workers serialise on **one row**: 31 wait at any moment. Each waiter holds a connection (pool pressure, see 03), and every update leaves a dead tuple on a hot row, so the version chain grows and each access gets slower until vacuum catches up. One worker has no lock waits and no contention overhead, hence better throughput.

Fixes:
1. **Allocate in blocks.** A worker takes a range in its own tiny transaction (`UPDATE ... SET next_issue_number = next_issue_number + 1000 RETURNING`), commits immediately, then assigns numbers from memory. Lock hold time drops from a whole create transaction to microseconds, once per thousand issues. Numbers from an abandoned block are skipped — gaps, which is acceptable: keys must be unique and increasing, not gap-free (deleted issues already leave gaps).
2. For ordinary interactive creates, keep the counter update as the **last** statement before commit to minimise hold time, or allocate in a separate short transaction and accept an occasional gap.
3. A database sequence per project is non-blocking and gap-tolerant, but hundreds of thousands of projects means hundreds of thousands of sequence objects: the schema-per-tenant catalog problem in miniature. Block allocation on the counter row gives the same behaviour without the catalog cost.

If a stakeholder insists on gap-free numbering, the serialisation is inherent; say so and negotiate the requirement.

#### K2. Custom fields

| Option | For | Against |
|---|---|---|
| Wide table with spare typed columns (`text_01..text_50`, ...) | Real columns, real types, ordinary B-tree indexes possible | A tenant with 900 fields does not fit; mostly-null rows; a per-tenant mapping from field to column; you still cannot index 50 spare columns for everyone |
| Entity-attribute-value table `(tenant_id, issue_id, field_id, value_*)` | Unlimited fields; one generic index `(tenant_id, field_id, value, issue_id)` serves equality and range on any field | An issue with 40 fields is 41 rows to write and read; multi-field filters become self-joins with poor estimates; several times the row count of `issue` |
| **JSONB column on the issue row** | One row per issue, one write; schema-free; GIN supports containment | Larger rows (TOAST for big documents); any change rewrites the whole document; only some predicates are indexable; weak planner statistics for keys inside the document |

**Choice: JSONB** for storage and common filtering, with the search engine as the general query surface. The issue is read and written as a unit far more often than it is filtered by custom fields.

**Index.** `GIN (custom_fields jsonb_path_ops)` supports containment: `custom_fields @> '{"cf_10021":"Ledger"}'`. `jsonb_path_ops` is smaller and faster than the default operator class but supports only containment and JSON-path match operators, not key-existence (`?`). Field ids are globally unique, so the key-value hash is selective without including the tenant. If you want the tenant in the same index, a multicolumn GIN with a `bigint` column needs the `btree_gin` extension.

**What it does not help:**
- **Sorting** by a custom field: GIN has no order. Sorting "by Story Points" means fetching all matches and sorting them.
- **Range** predicates (`"Story Points" > 5`, date ranges).
- Prefix or text search within values.
- Combined with `ORDER BY updated_at LIMIT 50`, the planner must choose between two bad options for some tenants (K3).

Those go to the search tier, where every field is indexed and sortable.

**The giant tenant.** Three offers, in ascending cost: (1) route its custom-field queries to its dedicated search index; (2) on its dedicated shard, where it is the only tenant, create ordinary expression indexes for its top few fields, for example `((custom_fields->>'cf_10021'), updated_at DESC)` — on a shared shard the equivalent is a partial index `WHERE tenant_id = 42`, feasible for a handful of tenants and never as a self-service feature; (3) "promote" a field to a real generated column for that shard. Every such index is operated per tenant, so it is an enterprise-tier capability with a strict budget.

#### K3. Tenant-skewed query plans

**The two plans** for `WHERE tenant_id = ? AND custom_fields @> ? ORDER BY updated_at DESC LIMIT 50`:

- **Plan A, filter first:** bitmap scan of the GIN index for the containment match, fetch those rows, check tenant, sort by `updated_at`, take 50. Cost is proportional to the number of matches. Catastrophic when the value is very common (millions of matches to fetch and sort).
- **Plan B, order first:** walk `(tenant_id, updated_at DESC)` newest to oldest, test each row's JSON, stop at 50 matches. Cost is proportional to how far you walk. Excellent when matches are common. Catastrophic when matches are **rare or absent** in a large tenant: for `megacorp` it may read all 50 million rows to find 12 matches — the 40-second query.

The planner picks using estimated selectivity. Its statistics are per table, not per tenant, and it knows little about values inside JSONB, so the estimate for "this tenant AND this field value" is rough at best.

**Why the console differs.** In a console you run the query with literal values; the planner builds a **custom plan** for exactly those values, using the most-common-values list (where `megacorp`'s tenant id certainly appears). In production the JDBC driver, after a statement has been executed a few times on a connection (pgjdbc's `prepareThreshold`, default 5), switches to a **server-side prepared statement**. PostgreSQL then, after several executions with custom plans, may adopt a **generic plan** built without knowing the parameter values, if its estimated cost looks no worse than the average custom plan. A generic plan is tuned for the "average" tenant, which is tiny, so the order-first plan looks fine. It is then reused for `megacorp` with a rare value. It is intermittent because it depends on which pooled connection has crossed which threshold, and it appears "after a deploy" because every connection starts counting again.

To reproduce: `PREPARE` the statement in a session and execute it six or more times, or set `plan_cache_mode = force_generic_plan` and run `EXPLAIN (ANALYZE, BUFFERS)`.

**Fixes, in order:**
1. **`plan_cache_mode = force_custom_plan`** for the search workload (set on the search pool in 4.3, or `SET LOCAL` per transaction). Planning each execution costs a fraction of a millisecond against queries that take tens; it removes the generic-plan lottery. Leave the default for the simple, uniform OLTP statements, where generic plans are a real saving.
2. **Bound the damage:** statement timeout on the search pool and per-tenant search concurrency (J2), so a bad plan is a failed query, not an incident.
3. **Route by shape:** arbitrary custom-field filters with sorting go to the search engine; the SQL fast path is reserved for shapes with a matching composite index, where there is only one sensible plan.
4. **Isolate the outlier:** on a dedicated shard the table statistics *are* the giant tenant's statistics, and the "average tenant" problem disappears.
5. If the SQL path must stay, restructure the query so there is no choice: select matching ids in a materialised CTE (filter first), then sort and limit. Use sparingly — this hard-codes Plan A, which is wrong for very common values.
6. Better statistics help at the margins: a higher statistics target on `tenant_id`, extended statistics on correlated system columns. They do not fix estimates inside JSONB.

Custom plans can still be wrong (the estimate for a rare JSON value is a guess), which is why items 2 and 3 are not optional.

#### K4. Row-level security

**Policy** (section 2):

```sql
ALTER TABLE issue ENABLE ROW LEVEL SECURITY;
ALTER TABLE issue FORCE  ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON issue
    USING      (tenant_id = current_setting('app.tenant_id')::bigint)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);
```

`USING` filters what can be read, updated, or deleted; `WITH CHECK` rejects inserting or updating a row into another tenant.

**Two ways it silently does nothing:**
1. **The application connects as the table owner or a superuser.** Owners bypass row-level security unless the table has `FORCE ROW LEVEL SECURITY`; superusers and roles with `BYPASSRLS` always bypass it. The application must use a dedicated non-owner role; migrations use a different one.
2. **The policy has an escape hatch.** A common pattern is `current_setting('app.tenant_id', true)` with a fallback such as "if not set, allow" for convenience in jobs. That converts a missing tenant into access to everything. Without the second argument, an unset variable raises an error; that is the fail-closed behaviour you want. Related: a new table added without a policy is unprotected — add a migration lint that every table with a `tenant_id` column has row-level security enabled and forced.

**PgBouncer transaction pooling.** `SET app.tenant_id = 42` is **session** state. In transaction mode the server connection returns to the pool at the end of each transaction and is handed to another client, with the setting still in place. The next client's transaction may run as tenant 42, or your own next transaction may land on a connection carrying someone else's value. This is a cross-tenant leak created by the mechanism meant to prevent one. Use **transaction-scoped** state: `SET LOCAL app.tenant_id = ...` or `SELECT set_config('app.tenant_id', $1, true)` as the first statement of every transaction (4.1). It is discarded at commit or rollback, so nothing survives on the connection. Corollary: all tenant-table access must be inside an explicit transaction; autocommit statements would have no tenant and correctly fail.

**Cost.** The policy predicate is added to every query on the table. With `tenant_id` as the leading index column and the application also supplying `tenant_id = ?`, the planner uses the same index and the overhead is small. Where it hurts:
- Queries that do **not** include the tenant in their own predicate now depend entirely on the policy for index selection. `current_setting` is stable, not immutable, so it is evaluated at execution; plans are usually fine, but verify with `EXPLAIN` under the application role, not as an owner (who sees a different plan).
- Functions in user-supplied predicates that are not marked leakproof cannot be pushed below the policy filter, which can turn an index scan into a filter over all the tenant's rows.
- Foreign-key checks and some internal operations bypass policies; do not treat row-level security as covering referential integrity across tenants. Include `tenant_id` in foreign keys.

Row-level security is the second barrier, not the first. The repository-level predicate remains mandatory: it gives better plans, better errors, and is testable without a database role matrix.

#### K5. Transition races

One statement decides both races: the conditional `UPDATE` in 4.4.

**Two users, same issue.** Both read version 12 in status "In Review". Both pass conditions and validators. Both issue the update with `version = 12 AND status_id = <In Review>`. The first to reach the row locks it; the second blocks. When the first commits, PostgreSQL at `READ COMMITTED` re-evaluates the second statement's predicate against the new row version: `version` is 13, zero rows match (mechanics as in 01 J4). The loser gets **409 STALE** with the current status and version; the client refreshes the issue and its available transitions. No automatic retry: unlike the trip commands in topic 01, the second user's intent ("move from In Review to Done") may no longer make sense, or may already be satisfied, so a person decides. If both chose the *same* transition, the client can treat a 409 whose `currentStatusId` equals the requested target as success.

**Workflow published in between.** The user's screen shows transitions from version 7. The administrator publishes version 8 and the user clicks.
- If the request arrives after the publish, the engine reads pointer = 8 and looks up the transition id in version 8. If the transition still exists from the issue's (effective) status, it proceeds under the **new** rules — conditions and validators of version 8 apply, which is correct. If it was removed, the user gets 409 `ILLEGAL_TRANSITION` and a refreshed list.
- If the publish commits between the engine's read and its update, the `EXISTS (... active_version = 7)` clause fails, zero rows are updated, and the user gets 409. Nothing is applied under rules that are no longer in force.

Publishing itself is `UPDATE workflow SET active_version = 8 WHERE ... AND active_version = 7`, so two administrators publishing concurrently are also serialised by a conditional update.

#### K6. Workflow publish that remaps issues

**What goes wrong with one `UPDATE` of 2 million rows in the publish transaction:**

*On the primary*
- The transaction runs for minutes. All 2 million rows are locked until commit; any user editing one of those issues blocks, holding a pooled connection while waiting (pool exhaustion mechanics in 03).
- Each row gets a new version, and `updated_at` and `status_id` are indexed, so every index receives 2 million new entries. 2 million dead tuples follow: table and index bloat, and a long autovacuum afterwards.
- The long-running transaction holds back the xmin horizon, so vacuum cannot clean dead rows for **every** table in the database for its duration.
- If it fails at 95% (statement timeout, deadlock with a user transaction, failover) everything rolls back, having already done all the I/O. The administrator retries and does it again.

*On the replicas*
- A multi-gigabyte WAL burst. Replicas apply it serially and fall behind; all tenants on the cluster read stale data, and anything gating on replica lag (bulk pacing, read-your-writes routing) degrades.
- Long queries on a replica may be cancelled for conflicting with replay, or replay is delayed further.

*In the event pipeline*
- 2 million outbox rows committed in one transaction. The CDC connector must process a single huge transaction (memory pressure or spill, a long pause for everything behind it in the WAL), then emits 2 million events at once: the indexer flood described in K7.
- The replication slot retains WAL while the connector digests it (see 01 K2).

*For other tenants*
- Shared I/O, buffer cache eviction, WAL and replica lag, vacuum debt, and event lag. It is the noisy-neighbour problem delivered through the database instead of the pool.

**Design: expand, migrate, contract.**

1. **Publish (instant).** Version 8 is stored with a `status_mapping` (`QA Review -> In Review`) and the pointer is flipped. No issue rows change. The engine reads statuses through `effectiveStatus()` (section 2): an issue stored as "QA Review" behaves as "In Review" for boards, transitions, and validators. Queries on status expand the same way (searching "In Review" also matches the mapped status ids). The administrator's publish returns in milliseconds and is correct immediately.
2. **Migrate (background).** A system bulk job (J7 machinery) rewrites stored statuses in chunks of about 1,000, by keyset, each chunk its own short transaction: `UPDATE issue SET status_id = :new, version = version + 1 WHERE tenant_id = :t AND issue_id = ANY(:chunk) AND status_id = :old`. It is idempotent (the `status_id = :old` guard), restartable, limited to one chunk in flight for the tenant, paced by replica lag, and emits events on the bulk lane. User edits interleave freely; a row a user changed meanwhile simply no longer matches.
3. **Contract.** When no rows remain in the old status, the mapping entry is dropped in a later definition version and the status can be deleted.

Lazy migration on write complements step 2: any transition or edit of an affected issue stores the effective status, so active issues converge immediately and the background job mostly handles dormant ones.

The general lesson, in one line for the interviewer: never make a control-plane action synchronous with an O(tenant data) rewrite; make the new configuration able to read old data, then migrate behind it.

#### K7. Per-tenant fairness in consumers

**Why one partition suffers.** With key = `tenant_id`, all of `megacorp`'s 5 million events hash to one partition. A partition is consumed serially by one consumer. If the indexer handles about 2,000 events/s on that partition, the import alone is over 40 minutes of work; with bulk-indexing overheads and the other tenants' traffic interleaved, hours. Every other tenant on that partition waits behind it in strict arrival order — head-of-line blocking. Other partitions and their consumers are idle. (General hot-key mechanics: 03 and 07.)

**Keying by issue id** (in practice `tenant_id:issue_id`, which keeps the only ordering that matters — per issue) spreads the import across all partitions, so no single partition is hours behind. But now the import consumes a slice of **every** partition's capacity: all tenants are somewhat delayed instead of a few being badly delayed. Total work is unchanged; the skew has been turned into a fleet-wide slowdown, and nothing distinguishes a user's single edit from one of 5 million import rows.

**Three designs.**

1. **At the producer: pace the source.** Bulk jobs are already chunked and paced (J7). Add event-pipeline feedback: the bulk worker checks the bulk lane's lag before each chunk and slows down when it exceeds a threshold. The cheapest fix, because the flood never forms. It does not help with floods from sources you do not control.
2. **At the topic level: lanes.** Bulk-originated events go to `issue.events.bulk` with its own consumer group and its own, smaller capacity (4.6). Interactive events never queue behind bulk ones. The indexer applies both with a version guard (01 K4), so cross-lane reordering for the same issue is harmless: a stale event is dropped. **Ship this first**: it is a routing flag in the outbox, a second listener container, and no new concurrency machinery, and it restores the 2-second freshness SLO for everyone not running an import. A further step is a quarantine lane, to which the events of any tenant exceeding a rate threshold are diverted.
3. **Inside the consumer: fair scheduling.** The poll thread sorts records into bounded per-tenant queues; workers take from tenants round-robin (or deficit round-robin weighted by tier), with at most N in flight per tenant; partitions are paused when buffers fill, while `poll()` keeps being called. A giant tenant then gets one share per round instead of everything it enqueued. This is the strongest fairness and the most code. It protects the bulk lane itself when several tenants import at once.

Shuffle-sharding tenants across the bulk lane's partitions (a tenant's bulk events use a small fixed subset of partitions) further limits how many tenants any one importer can delay.

**Offsets with out-of-order processing.** A committed offset means "everything before this is done". If the consumer processes tenant B's record at offset 120 before `megacorp`'s at offset 100, it can commit only up to the lowest unfinished offset. Track completions per partition and commit the highest contiguous completed offset (01 K7). Fair scheduling therefore *widens* the window of processed-but-uncommitted records, which has two consequences: more redelivery after a crash or rebalance (handlers are idempotent, so this is cost, not corruption), and a need to **bound the buffer** — pause the partition when the gap between the committed offset and the newest fetched record exceeds a limit, otherwise one slow tenant pins the committed offset while memory grows. Past that bound, fairness within a partition yields to backpressure, which is another reason for lanes: they keep the slow tenant out of the partition entirely.

**[Staff] Observing per-tenant staleness.**
- Measure **event age at completion** (now minus the event's commit time) in the consumer, not partition lag. Publish it as a histogram labelled by lane and tier only.
- Keep a bounded **top-K** of tenants by current backlog and by oldest unprocessed event age, in the consumer's memory, exposed as a debug endpoint and sampled into logs. This answers "who is the noisy tenant" and "who is the victim" without a label per tenant.
- Maintain a per-tenant **freshness watermark**: the indexer writes "last indexed event time" for a tenant (throttled, for example at most once per 5 s) to Redis or a small table. Support tooling and the search API read it on demand; the API can return it alongside results so the UI can say "results may be up to N seconds behind".
- **Synthetic canaries:** a handful of test tenants, deliberately placed across partitions, lanes, and cells, write an issue every few seconds and measure time-to-searchable. That is a direct per-tenant SLO measurement with fixed cardinality, and it pages before customers notice.
- Define the SLO as "percentage of tenants whose p99 time-to-searchable is under 2 s", computed from sampled per-tenant data in the logging or analytics pipeline, rather than as a fleet-wide average that one healthy majority can hide a suffering minority behind.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| Thousands of tenants time out while the database "looks slow" | One tenant holds the whole shared pool and floods the cluster with slow queries | Per-tenant semaphore before the pool; pool per workload class; statement timeout; do not scale out |
| Heap grows with tenant count; metrics system struggles | Per-tenant bulkhead/metric objects in an unbounded registry; unbounded per-tenant caches | Caffeine-bounded semaphores and caches (by weight); label by tier, track tenants with top-K |
| 240,000 database connections | Every pod pooled to every cluster | Cells, smaller class-specific pools, PgBouncer transaction pooling |
| A user sees another tenant's data | Tenant `ThreadLocal` not cleared, defaulted, or missing from a cache key | Scoped fail-closed context; tenant-prefixed keys; row-level security as second barrier |
| Nightly job writes every tenant's rows to one shard | Tenant switched inside a transaction; routing datasource already bound | One scope and one transaction per tenant; guard against tenant switch |
| Row-level security does nothing, or leaks | Owner/superuser role; permissive fallback; session `SET` behind a transaction pooler | Non-owner role, `FORCE`, no fallback, `set_config(..., true)` per transaction |
| Same query: 40 ms usually, 40 s sometimes, for one tenant | Generic plan from server-side prepared statements, tuned for the average (tiny) tenant; order-first plan on a rare value | `plan_cache_mode=force_custom_plan` for search; timeouts; route to search tier; dedicated shard |
| Parallel import slower than serial | All creates serialise on the project's counter row | Allocate issue numbers in blocks in a separate short transaction; accept gaps |
| Transition applied under an outdated workflow | Cached mutable configuration | Immutable versions; pointer read in-transaction and re-checked in the conditional `UPDATE` |
| Publish freezes a shard and floods events | O(tenant data) rewrite inside a control-plane transaction | Expand/contract: status mapping at read time, chunked paced background migration |
| Search hours stale for some tenants during another's import | Tenant-keyed hot partition; bulk and interactive events in one lane | `tenant:issue` key, separate bulk lane, producer pacing, fair scheduling in the consumer |
| "Fleet lag is fine" while a tenant is stale | Lag measured per partition, SLO per tenant | Event-age histograms, top-K backlog, per-tenant watermark, canary tenants |
