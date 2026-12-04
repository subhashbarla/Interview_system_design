# 10 — Problem: Multi-Tenant Issue Tracker with Configurable Workflows (Atlassian)

**Self-test sheet. No answers here.** Reference guide: `10-solution-multi-tenant-workflow-engine.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** noisy neighbour (one tenant starving shared threads and connections), connection explosion and pool exhaustion with tenant-sharded datasources, tenant-skewed indexing and query plans for ad-hoc search, per-tenant unfairness in Kafka consumers.
**Patterns under test:** State (data-driven, tenant-configured workflow), Bulkhead (per tenant and per workload class), Specification (query filters).

---

## 1. Business and scale context

### Problem statement

You own the **Issue Service** of a cloud issue tracker in the style of Jira. Every customer organisation is a **tenant**. Tenants create projects and issues, and each tenant's administrators configure their own **workflows**: the statuses an issue can be in, the transitions between them, who may perform each transition (conditions), what must be true first (validators), and what happens afterwards (post-functions such as "assign to reporter" or "set resolution").

Users search issues with an ad-hoc query language (`project = PAY AND status in ("In Review", Blocked) AND "Team" = Ledger ORDER BY updated DESC`). Tenants also define **custom fields**, so the set of filterable columns differs per tenant.

All tenants share the same fleet of stateless application pods and the same sharded database fleet. A two-person startup and a 60,000-seat bank are both "one tenant".

### Scale

| Metric | Value |
|---|---|
| Tenants | 250,000 |
| Daily active users | 10 million |
| Issues stored today | 5 billion |
| Tenant skew | median tenant 8,000 issues; top 1% of tenants (2,500) hold about 60% of all issues; largest tenant 50 million issues |
| New issues per day | 3 million (average 35/s, peak 400/s) |
| Issue updates and transitions per day | 30 million (average 350/s, peak 4,000/s) |
| Issue views and board loads | peak 40,000/s |
| Ad-hoc searches per day | 200 million (average 2,300/s, peak 12,000/s) |
| Issue row | about 4 KB including custom fields |
| Changelog entry | about 0.5 KB |
| Issue storage, 5 years | existing 5B x 4 KB = 20 TB, plus 3M x 4 KB x 365 x 5 = about 22 TB; about 42 TB before replication |
| Changelog storage, 5 years | 30M x 0.5 KB x 365 x 5 = about 27 TB of new entries before replication |
| Workflow definitions | about 6 per tenant on average = 1.5 million; 5–200 KB each as JSON |

### Functional requirements

1. Create, view, edit issues; issue keys are `<PROJECT>-<number>`, unique and increasing per project.
2. Tenant administrators define and publish workflows; a transition is allowed only if the current published workflow permits it and all conditions and validators pass.
3. Ad-hoc search over system fields and tenant-defined custom fields, with sorting and pagination.
4. Bulk operations: transition, edit, or import up to hundreds of thousands of issues in one request.
5. Every change emits an event for search indexing, automation rules, webhooks, and notifications.

### Non-functional requirements

1. **Tenant isolation of data is absolute.** One tenant must never read or write another tenant's rows.
2. **Tenant isolation of performance:** no single tenant's activity may push another tenant outside its SLO.
3. Issue view p99 under 100 ms; transition p99 under 200 ms; search p99 under 800 ms.
4. Availability 99.95% measured **per tenant**, not as a fleet average.
5. Search results reflect a change within 2 seconds at p99.

---

## 2. Architecture and scale pressure tests

**A1. Tenancy model.** Compare database-per-tenant, schema-per-tenant, and shared schema with a `tenant_id` column. Put numbers on each for 250,000 tenants. Which do you choose, and what do you do about the 50-million-issue tenant?

**A2. Tenant directory.** Every request must be mapped from a hostname to a tenant and from a tenant to a shard. Where does that mapping live, how is it cached, and what happens when it is unavailable or stale (for example, just after a tenant is moved to another shard)?

**A3. Connection explosion.** You have 300 application pods and 40 PostgreSQL clusters. Each pod keeps a HikariCP pool of 20 per cluster "so any pod can serve any tenant". Do the arithmetic. What breaks, and how do you restructure the fleet so the numbers work?

**A4. Blast radius.** A tenant misbehaves (runaway script, pathological query, giant import). With your design, exactly which other tenants can notice, and why? How would a cell-based layout or shuffle sharding change the answer?

**A5. Search architecture.** Do ad-hoc queries run on PostgreSQL, on a search engine, or both? How do you route and isolate tenants inside the search tier? A user creates an issue and immediately searches for it — what do they see?

**A6. Consistency versus availability.** For each of these, say which side you pick and what the user-visible anomaly is: issue transitions; search results; the workflow definition cached in each pod just after an administrator publishes a change.

**A7. [Staff] Residency and restore.** A large customer requires that all its data stay in the EU and asks for a point-in-time restore of **only its own** data after an administrator's bad bulk edit. What does your tenancy model make easy or hard? List the data stores people forget when they say "the data is in the EU".

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Noisy neighbour incident.** Each pod: Tomcat 200 threads, one HikariCP pool of 20 for the shard cluster it serves, 30 pods in the cell. Tenant `megacorp` (50 million issues) deploys a dashboard that fires an unindexed custom-field search taking about 3 seconds, and a script holding 600 such requests in flight. Within two minutes, 6,000 other tenants on the same cluster see timeouts on simple issue views.
- Give the causal chain with numbers.
- Which metrics show that this is one tenant and not a database problem? What is the trap in tagging metrics by tenant id?
- What is the immediate mitigation, and what is the permanent design?

**J2. Bulkhead design.** Design the per-tenant bulkhead.
- Why not a thread pool per tenant?
- Resilience4j gives you a `BulkheadRegistry` that creates a bulkhead per name. What goes wrong if you name them by tenant id?
- What exactly do you limit, where in the request path does the limit sit, and what does a rejected caller receive?
- Per-tenant limits protect tenants from each other. What protects interactive traffic from search and bulk traffic of the *same* or *many* tenants?
- The limit is enforced per pod. Is that enough?

**J3. Tenant context.** The tenant is held in a `ThreadLocal` set by a servlet filter and read by an `AbstractRoutingDataSource`.
- A support ticket shows a user briefly seeing another company's project list. Name three ways a `ThreadLocal` tenant context produces that, and the rule that makes each impossible.
- A nightly job is written as one `@Transactional` method that loops over tenants, setting the tenant context inside the loop. What actually happens, and why?
- What happens to the context in `@Async` methods, in Kafka listeners, and with virtual threads?

**J4. Workflow engine.** In topic 01 the trip lifecycle was one class per state. Here, statuses and transitions are **data** created by tenant administrators at runtime.
- Redesign the State pattern for this. Show the core types and the transition algorithm.
- Where do conditions, validators, and post-functions fit, and how are they instantiated from tenant configuration?
- A post-function is "call the tenant's webhook". Where does it run?
- [Staff] Product wants tenants to write custom script conditions. What are the risks in a shared JVM and what would you insist on?

**J5. Specification pattern.** Design the path from the query string to the database.
- Show how the Specification pattern represents `status in (...) AND "Team" = Ledger`.
- Who adds the `tenant_id` predicate, and why does it matter who?
- What guard rails stop a legal query from being a denial of service?
- How do you paginate to page 500 of a result set?

**J6. Workflow definition cache.** A teammate caches parsed workflows in a `ConcurrentHashMap<Long, Map<Long, WorkflowDefinition>>` keyed by tenant. Heap usage climbs for days after each deploy until pods are OOM-killed.
- Estimate the steady-state size.
- Design the replacement cache: key, bound, eviction.
- An administrator publishes a new workflow version. How does every pod find out, and what protects correctness on the pods that have not found out yet?

**J7. [Staff] Bulk operations.** An administrator selects 200,000 issues and clicks "Transition to Done". Design this end to end: API shape, execution model, chunking, fairness against other tenants and against the same tenant's interactive users, partial failure, progress, and cancellation. Why must each issue still go through the workflow engine?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Core indexes and issue numbers.**
- Give the primary key and the indexes for: open an issue by key (`PAY-1234`), load a project board by status, "my open issues", and the default cross-project list sorted by last update. Justify column order.
- Issue numbers must be unique and increasing per project. A tenant imports 500,000 issues into one project using 32 parallel workers, and throughput is worse than with one worker. Why, and what do you change?

**K2. Custom fields.** Tenants define their own fields; one tenant has 900 of them.
- Compare a wide table with spare columns, an entity-attribute-value table, and a JSONB column. Choose one.
- Which index supports `"Team" = Ledger`? Which queries does that index *not* help (think sorting and ranges)?
- You cannot create an index per tenant per field. What do you offer the giant tenant?

**K3. Tenant-skewed query plans.** The same parameterised search runs in 15 ms for small tenants and usually 40 ms for `megacorp`. After a deploy, it intermittently takes 40 seconds for `megacorp` only, and `EXPLAIN` in a console shows a fast plan.
- The query is `WHERE tenant_id = ? AND custom_fields @> ? ORDER BY updated_at DESC LIMIT 50`. What two plans is the planner choosing between, and when is each catastrophic?
- Why does the console show a different plan from production? What do JDBC server-side prepared statements have to do with it?
- Give the fixes in order of preference.

**K4. Row-level security.** You add PostgreSQL row-level security as defence in depth, with the tenant id in a session variable.
- Write the policy. What are the two classic ways it silently does nothing?
- You run PgBouncer in transaction pooling mode. What goes wrong with `SET app.tenant_id = ...`, and what is the correct form?
- What is the cost on query planning and where can it hurt?

**K5. Transition races.** Two users transition the same issue at the same moment; separately, an administrator publishes a new workflow version between a user loading the issue screen and clicking the transition.
- What single SQL statement decides each race?
- What does the losing user see in each case?

**K6. Workflow publish that remaps issues.** An administrator publishes a workflow that deletes the status "QA Review" and maps it to "In Review". The tenant has 2 million issues in "QA Review". The first implementation runs one `UPDATE` in the publish transaction.
- List everything that goes wrong, on the primary, on the replicas, in the event pipeline, and for other tenants.
- Design a publish that is instant for the administrator and safe for the shard.

**K7. Per-tenant fairness in consumers.** `issue.events` is keyed by `tenant_id` and consumed by the search indexer. `megacorp` runs a 5-million-issue import. Other tenants on the same partition report that search is hours stale; tenants on other partitions are fine.
- Explain. Why does keying by issue id instead fix one problem and create another?
- Give three designs for fairness, at the producer, at the topic level, and inside the consumer, and say which you ship first.
- How do offsets work if the consumer processes tenants out of arrival order?
- [Staff] Your SLO is per tenant. Kafka lag is per partition. How do you observe "tenant X is 40 minutes stale" without a metric label for each of 250,000 tenants?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Add `tenant_id` to every table" and stops; fixes the noisy neighbour by scaling pods or raising the pool; one thread pool per tenant; trusts a `ThreadLocal` without a fail-closed rule; "Kafka key = tenant id" with no thought for skew |
| Senior | Correct connection arithmetic and a cell or pooler fix; semaphore-based per-tenant limits plus workload-class pools; tenant-leading composite indexes and a reasoned JSONB/GIN choice; data-driven workflow engine with a conditional update; separates bulk from interactive traffic in both the request path and Kafka |
| Staff | All of the above plus: explains generic-plan skew and fixes it deliberately; fail-closed tenant context with row-level security as a second barrier; expand/contract workflow publish; fairness measured per tenant without unbounded metric cardinality; knows what the shared schema costs for residency and per-tenant restore and has an answer for giant tenants |
