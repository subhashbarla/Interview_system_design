# 03 — Questions: Spring Ecosystem (S01–S40)

**Self-test sheet. No answers here.**
Answers: `03-spring-ecosystem-answers-part1.md` (S01–S10), `-part2.md` (S11–S20), `-part3.md` (S21–S30), `-part4.md` (S31–S40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** Spring Boot internals and lifecycle (S01–S06), Spring Data JPA and Hibernate (S07–S15), connection pooling and `@Transactional` (S16–S22), Spring Security, OAuth2/OIDC and zero trust (S23–S30), Spring Cloud (S31–S35), REST API design and idempotency (S36–S40).

---

## Spring Boot internals and lifecycle

### S01 — Ninety-five seconds to start, and Kubernetes keeps killing it

**Scenario.** A Spring Boot 3.3 service with 1,400 beans, 220 JPA entities and 35 Feign clients takes 95 s to start on a 1-CPU pod. The liveness probe starts after 60 s, so pods are killed mid-startup and loop. During a traffic spike, autoscaling added 40 pods and none became ready for four minutes.

**Ask.** Find where startup time goes and reduce it; fix the probe design in the meantime.

**Follow-ups**
1. How do you measure startup by phase and by bean?
2. What does a 1-CPU limit do to startup specifically?
3. What do lazy initialisation, deferred repository bootstrap and trimming auto-configuration each buy and risk?
4. What do CDS/AOT cache, Spring AOT and native image offer, and at what cost?
5. Which probe should cover startup, and how do you configure it?

**Senior answer:** adds a startup probe, enables lazy init, raises CPU.
**Staff answer:** profiles startup with the startup endpoint/JFR, attacks the biggest phases (entity metadata, scanning, eager clients), weighs lazy init against first-request latency and late failure, uses a CPU burst for startup, and sets a startup-time budget in CI.

### S02 — A database blip restarted all eighty pods

**Scenario.** The database had a 40 s failover. Every pod's liveness probe (`/actuator/health`) returned DOWN because the `db` health indicator failed; Kubernetes restarted all 80 pods at once. They then all started together, opened connections simultaneously and overloaded the new primary. A 40 s incident became 14 minutes.

**Ask.** Redesign the health model.

**Follow-ups**
1. What question does each probe answer: liveness, readiness, startup?
2. Which dependencies, if any, belong in readiness?
3. How do Spring Boot health groups and availability states map to this?
4. All pods going unready at once also causes an outage. How do you handle a shared dependency failing?
5. How do you prevent the reconnect stampede?

**Senior answer:** removes the database from liveness and uses the readiness group.
**Staff answer:** defines liveness as "this process cannot recover", keeps shared dependencies out of both probes or handles them with degradation, staggers reconnection with jitter and pool settings, and tests the behaviour with fault injection.

### S03 — Every rolling deploy produces a burst of 502s

**Scenario.** Each deploy of a Boot service behind an ingress produces 1–2% errors for about 20 s: 502s from the ingress, `ClosedChannelException` in clients and some Kafka messages processed twice. `server.shutdown` is at its default, the pod's grace period is 30 s and there is no `preStop` hook.

**Ask.** Describe the exact race and configure a clean shutdown for HTTP and for message listeners.

**Follow-ups**
1. What happens, in order, between pod deletion and SIGKILL, and what runs in parallel?
2. What does graceful shutdown in Boot do for in-flight HTTP requests?
3. Why is a short pre-stop delay usually still needed?
4. How should Kafka listener containers and `@Scheduled` tasks stop?
5. How do long-lived connections (keep-alive, WebSocket, gRPC) change this?

**Senior answer:** enables graceful shutdown and adds a `preStop` sleep.
**Staff answer:** explains asynchronous endpoint removal versus SIGTERM, aligns Boot's shutdown phase timeout with the grace period, drains listeners and commits offsets, handles keep-alive with connection draining, and verifies with deploy-under-load tests.

### S04 — Adding one dependency changed production behaviour

**Scenario.** A developer added a library for PDF generation. It transitively brought in a second JSON library and `spring-boot-starter-security`. After deploy, every endpoint returned 401, dates in responses changed format and a second `DataSource` bean caused `NoUniqueBeanDefinitionException` in one profile only.

**Ask.** Explain how auto-configuration decides what to create, and how you would prevent this class of surprise.

**Follow-ups**
1. How do conditional annotations and ordering drive auto-configuration?
2. How do you see what was configured and why?
3. How do you control transitive dependencies across 200 services?
4. When should a platform team write its own starter, and what are the rules for a good one?
5. How would CI catch this before production?

**Senior answer:** reads the conditions report and excludes the unwanted starters.
**Staff answer:** explains classpath-driven conditions and back-off, manages dependencies through a platform BOM with dependency locking and diff checks, writes disciplined starters, and adds context and contract tests that fail on configuration drift.

### S05 — The actuator endpoint on the public internet

**Scenario.** A security researcher reports that `https://api.example.com/actuator/env` and `/actuator/heapdump` are reachable. The heap dump contains database passwords, JWT signing keys and customer data. The service set `management.endpoints.web.exposure.include=*` "for debugging" two years ago.

**Ask.** Run the incident and then fix the design.

**Follow-ups**
1. What do you do in the first hour?
2. Which secrets must be rotated, and in what order?
3. How should management endpoints be exposed and secured?
4. How do you find every other service with the same problem?
5. How do secrets get into Spring applications so that a dump is less damaging?

**Senior answer:** restricts exposure, moves actuator to a separate port, rotates secrets.
**Staff answer:** treats it as a breach (containment, evidence, rotation plan, notification), puts management on an internal-only port with network policy and auth, scans the fleet, sets secure defaults in the platform starter, and moves to short-lived credentials.

### S06 — Turning on virtual threads in Spring Boot

**Scenario.** A team sets `spring.threads.virtual.enabled=true` on a Boot 3.4 / JDK 21 service that uses Tomcat, Spring Data JPA with HikariCP (pool of 20), `@Async`, `@Scheduled`, a Kafka listener and Micrometer tracing. Throughput improved in tests; in production they see connection timeouts and missing trace context in some logs.

**Ask.** Say exactly which parts of a Boot application change when that property is set, and what must be reviewed first.

**Follow-ups**
1. Which executors and containers switch to virtual threads?
2. What now limits concurrency in front of the database?
3. What happens to thread-bound context (security context, transactions, MDC, tracing)?
4. Which libraries need version checks?
5. Would you enable it fleet-wide by default?

**Senior answer:** knows Tomcat and async executors switch; adds limits around the pool.
**Staff answer:** enumerates the affected components, reintroduces explicit concurrency limits, verifies context propagation and pinning with tests, defines readiness criteria per service, and rolls out by cohort. See also J01–J03.

---

## Spring Data JPA and Hibernate

### S07 — One endpoint, 1,201 queries

**Scenario.** `GET /orders?customerId=…` returns 200 orders with their lines and each line's product. Logs show 1,201 SQL statements and 2.8 s response time. A developer added `JOIN FETCH` for lines and products together with `Pageable` and got `HHH000104: firstResult/maxResults specified with collection fetch; applying in memory`, and the pod ran out of memory.

**Ask.** Explain both problems and give the options.

**Follow-ups**
1. Where does each of the 1,201 queries come from?
2. Why does a collection fetch join break pagination?
3. Compare fetch joins, entity graphs, batch fetching and DTO projections.
4. What happens when two collections are fetch-joined?
5. How do you stop N+1 regressions from shipping?

**Senior answer:** uses fetch joins or `@BatchSize` and knows the pagination problem.
**Staff answer:** explains lazy-loading mechanics and the row-multiplication behind in-memory pagination, uses the two-query ID pattern or projections for read paths, and adds query-count assertions to tests.

### S08 — The pool is exhausted and nobody is running a query

**Scenario.** HikariCP (20 connections) reports all connections active and requests time out, yet the database shows the sessions `idle`. The endpoints load an entity, call a slow external pricing API (2–5 s), then render JSON that touches lazy associations. `spring.jpa.open-in-view` is at its default.

**Ask.** Explain why connections are held and what the right boundary is.

**Follow-ups**
1. What does open-session-in-view do, and why is it the default?
2. When is the connection acquired and released, with and without it?
3. What breaks when you turn it off, and how do you fix that properly?
4. How would you find endpoints that hold connections across remote calls?
5. What is the throughput ceiling in the current design?

**Senior answer:** disables open-in-view and fixes lazy-loading exceptions.
**Staff answer:** computes capacity (20 connections ÷ hold time), restructures so no connection is held across remote calls or rendering, uses DTOs at the service boundary, and detects leaks with pool metrics and thresholds.

### S09 — A read-only export that takes twelve seconds and issues updates

**Scenario.** An export loads 50,000 entities, maps them to CSV and returns. It takes 12 s, of which only 1.5 s is SQL, and occasionally writes `UPDATE` statements for rows nobody changed. Heap usage spikes by 1.2 GB per request.

**Ask.** Explain the cost of the persistence context here and the unexpected updates.

**Follow-ups**
1. What does Hibernate do at flush time for each managed entity?
2. What causes updates when nothing was changed in business terms?
3. What does `@Transactional(readOnly = true)` change?
4. What are the right tools for a large read: projections, streaming, stateless sessions?
5. How do you stream from the database without loading the whole result set?

**Senior answer:** uses read-only transactions and DTO projections.
**Staff answer:** explains snapshot-based dirty checking and its memory cost, identifies mutation-on-read sources (converters, setters, collections), streams with fetch size and periodic clearing or bypasses the ORM for bulk reads.

### S10 — `saveAll` of 100,000 rows takes four minutes

**Scenario.** A nightly import calls `repository.saveAll(list)` for 100,000 new entities. It issues 100,000 single inserts despite `hibernate.jdbc.batch_size=50`. The entities use `GenerationType.IDENTITY`. Memory grows through the run and the last 10% is much slower than the first.

**Ask.** Explain why batching is not happening and why it slows down.

**Follow-ups**
1. Why does identity generation defeat JDBC batching?
2. What does a sequence with a pooled optimiser change?
3. What do `order_inserts` and `order_updates` do?
4. Why does the persistence context slow things down, and what is the pattern to avoid it?
5. When do you bypass JPA entirely?

**Senior answer:** switches to sequences, sets batch properties, flushes and clears periodically.
**Staff answer:** explains the insert-time ID requirement, allocation-size trade-offs, driver-level rewrite of batches, persistence-context growth, and chooses bulk load paths for volume. See also D38.

### S11 — The second-level cache keeps serving yesterday's prices

**Scenario.** Product prices are cached in Hibernate's second-level cache backed by a clustered provider across 30 pods. Prices are also updated by a nightly SQL script and by a bulk JPQL update. Customers see stale prices for hours; after enabling the query cache "to help", the database load increased.

**Ask.** Explain what the second-level cache knows about and what it does not, and decide whether it should exist here.

**Follow-ups**
1. What is cached at the entity, collection and query levels?
2. How do the concurrency strategies differ?
3. Why do out-of-band writes and bulk updates cause staleness or mass eviction?
4. Why can the query cache make things worse?
5. What would you use instead for price reads?

**Senior answer:** evicts on bulk updates and disables the query cache.
**Staff answer:** explains invalidation scope and its blind spots, treats price as data needing explicit freshness guarantees, moves to an application-level cache with event-driven invalidation and TTL as backstop, and questions hidden caches in the ORM.

### S12 — The cache expired and the database fell over

**Scenario.** A catalogue endpoint uses `@Cacheable` with Redis and a 10-minute TTL. At 10:00:00 the key for the home page expires; 4,000 concurrent requests all miss and run the same 800 ms query; the database saturates and latency stays high for minutes. Separately, a method annotated `@CacheEvict` called from within the same class does not evict, and users sometimes see old data after an update.

**Ask.** Fix the stampede, the eviction bug and the staleness race.

**Follow-ups**
1. What are the options against a stampede, and what does `sync = true` actually cover?
2. Why does the self-invoked annotation not work?
3. Describe the race between an update and a concurrent cache fill.
4. Evict or update the cache on write? In or after the transaction?
5. What happens when Redis itself is slow or down?

**Senior answer:** adds locking or early refresh, fixes the proxy call, evicts after commit.
**Staff answer:** uses per-key single-flight plus jittered TTLs and stale-while-revalidate, explains proxy-based advice, closes the fill/update race with versioning or delayed double delete, and wraps the cache in timeouts and a breaker so it degrades instead of failing.

### S13 — `OptimisticLockingFailureException` at 400 per minute

**Scenario.** An inventory entity with `@Version` is updated by checkout, returns and a stock-sync job. On popular items the service throws optimistic locking failures 400 times a minute; users see errors. One team "fixed" their endpoint by loading the entity fresh and copying fields from the request — and overwrote a concurrent change.

**Ask.** Explain when optimistic locking is the right tool, and fix both problems.

**Follow-ups**
1. What does the version check do in SQL terms?
2. How should retries be structured, and where is the transaction boundary?
3. Why did the "fix" lose an update, and how should the version travel to the client?
4. When should you switch to pessimistic locking or atomic updates?
5. How would you redesign a hot counter?

**Senior answer:** retries the whole transaction and passes the version through the API.
**Staff answer:** matches the mechanism to contention level, uses atomic SQL decrements or reservations for hot rows, carries versions as ETags end to end, and bounds retries with backoff.

### S14 — The entity that serialised half the database

**Scenario.** A controller returns a JPA `Customer` entity directly. Entities use Lombok `@Data`. In production a single request produced a 40 MB response and 9,000 queries; another threw `StackOverflowError`; and a `HashSet<Order>` "lost" an entity after it was saved.

**Ask.** Explain all three and state the rules that prevent them.

**Follow-ups**
1. How does JSON serialisation interact with lazy associations and bidirectional relations?
2. What is wrong with generated `equals`, `hashCode` and `toString` on entities?
3. How should entity identity be defined?
4. What is the cost of DTO mapping, and how do you keep it manageable?
5. What security problem does exposing entities create?

**Senior answer:** returns DTOs and writes `equals`/`hashCode` by hand.
**Staff answer:** explains proxy traversal, identity semantics across entity states, mass-assignment and data-exposure risks, and enforces the boundary with architecture tests.

### S15 — A paged search that spends most of its time counting

**Scenario.** A search endpoint uses `Page<T> findAll(Specification, Pageable)` over 300 million rows. The data query takes 40 ms; the automatically issued `count` query takes 6 s. A separate "export all" path calls `findAll()` and dies with `OutOfMemoryError`.

**Ask.** Redesign the pagination and the export.

**Follow-ups**
1. Why is the count expensive, and what are the alternatives?
2. `Page` versus `Slice` versus keyset scrolling: what does each need from the query?
3. How do dynamic filters interact with indexes?
4. How do you stream a large result with JPA and your driver?
5. How do you protect the database from arbitrary filter combinations?

**Senior answer:** uses `Slice` or keyset pagination and streams the export.
**Staff answer:** removes exact counts or makes them approximate/cached, constrains filter combinations to indexed paths, configures cursor-based fetching correctly, and adds query budgets and timeouts. See also D02.

---

## Connection pooling and @Transactional

### S16 — 300 pods × 50 connections

**Scenario.** A service scaled to 300 pods, each with `maximumPoolSize=50`. PostgreSQL has `max_connections=2000` and is refusing connections; when it does accept them, it thrashes at 1,500 active sessions on 32 cores. A proposal: raise `max_connections` to 20,000.

**Ask.** Explain how to size pools from the database's point of view and fix the topology.

**Follow-ups**
1. Why does more concurrency in the database reduce throughput past a point?
2. How do you size a pool per pod, and how does that change with autoscaling?
3. What does a connection proxy in transaction mode give you, and what breaks?
4. How should `minimumIdle`, `maxLifetime` and timeouts be set?
5. What happens during a deploy, when old and new pods overlap?

**Senior answer:** shrinks the pools and adds a pooler.
**Staff answer:** reasons from database cores and queueing, budgets connections across the fleet including surge, uses a pooler with awareness of session-state limitations, and makes the budget an enforced platform parameter.

### S17 — A slow payment provider exhausted the connection pool

**Scenario.** `@Transactional placeOrder()` inserts an order, calls the payment provider over HTTP, then updates the order. The provider slowed from 200 ms to 8 s. Within a minute HikariCP timed out on every endpoint, including ones that never touch payments.

**Ask.** Explain the coupling and restructure the method.

**Follow-ups**
1. When is the connection taken and for how long?
2. How do you split the work so no transaction spans the HTTP call, and what consistency problem does that create?
3. What does Hikari's leak detection tell you?
4. How do you bound the damage with timeouts and bulkheads?
5. How do you find this pattern in a large codebase?

**Senior answer:** moves the remote call outside the transaction.
**Staff answer:** quantifies pool capacity versus hold time, splits into short transactions with a state machine and idempotent provider calls, isolates pools or limits per use case, and adds detection for remote calls inside transactions.

### S18 — The transaction that did not roll back

**Scenario.** Three bugs in one sprint: (a) a `@Transactional` method called from another method in the same class committed partial data; (b) a method throwing a checked `IOException` committed; (c) a `catch` block logged an exception from a repository call and the transaction later failed with `UnexpectedRollbackException`.

**Ask.** Explain each from how Spring implements declarative transactions.

**Follow-ups**
1. How is the transactional advice applied, and what bypasses it?
2. What are the default rollback rules, and why?
3. What does rollback-only mean, and who set it in case (c)?
4. What are the alternatives to proxy-based advice?
5. How do you test transactional behaviour reliably?

**Senior answer:** knows self-invocation and the checked-exception rule.
**Staff answer:** explains proxy interception, rollback rules, participating transactions and rollback-only marking, uses `TransactionTemplate` where explicit boundaries are clearer, and tests against a real database.

### S19 — `REQUIRES_NEW` deadlocked the pool

**Scenario.** An audit logger uses `@Transactional(propagation = REQUIRES_NEW)` so audit rows survive a rollback. Under load with 10 request threads and a pool of 10, the service hangs: every thread holds one connection and waits for a second. Elsewhere, the audit insert blocks on a row lock held by its own outer transaction.

**Ask.** Explain both hangs and design audit logging properly.

**Follow-ups**
1. How many connections can one thread need with nested propagation?
2. What is the pool-sizing rule to avoid this deadlock, and why is it a poor fix?
3. `REQUIRES_NEW` versus `NESTED`: what is the difference in the database?
4. Why can the inner transaction block on the outer one?
5. What are better designs for audit that must survive rollback?

**Senior answer:** increases pool size or removes `REQUIRES_NEW`.
**Staff answer:** identifies pool-starvation deadlock and self-blocking, explains savepoints versus separate connections, and moves audit out of the request connection (async with durable buffer, or log-based).

### S20 — Read-only transactions routed to replicas return stale data

**Scenario.** A routing `DataSource` sends `@Transactional(readOnly = true)` methods to replicas. Two bugs appear: some read-only methods still hit the primary, and a "create then fetch" flow returns 404 right after creation. Replica lag is typically 100 ms.

**Ask.** Explain how the routing decision is made and when, and make the routing correct.

**Follow-ups**
1. Why can the routing key be unavailable when the connection is obtained?
2. What happens when a read-only method is called inside a read-write transaction?
3. How do you handle read-after-write?
4. What does `readOnly` actually do in Spring, Hibernate and the driver?
5. How do you take lagging replicas out of rotation?

**Senior answer:** uses a lazy connection proxy and reads from the primary after writes.
**Staff answer:** explains connection acquisition timing and propagation effects, makes consistency requirements explicit per use case, implements lag-aware routing and fallback, and monitors routing decisions. See also D15.

### S21 — The event was published; the transaction rolled back

**Scenario.** A service publishes to Kafka inside a `@Transactional` method. Sometimes consumers receive events for data that was rolled back; sometimes a listener using `@EventListener` reads the database and does not find the row. A move to `@TransactionalEventListener(AFTER_COMMIT)` fixed those, but now a crash after commit loses the event, and `@Async` listeners throw `LazyInitializationException`.

**Ask.** Walk through each variant's failure mode and give the reliable design.

**Follow-ups**
1. What can a listener see in each transaction phase?
2. Why does `AFTER_COMMIT` lose events on crash?
3. What happens to the persistence context in an `@Async` listener?
4. Does a Kafka transaction manager chained with JPA solve this?
5. Where does the outbox fit into Spring?

**Senior answer:** uses `AFTER_COMMIT` listeners and passes IDs, not entities.
**Staff answer:** separates in-process notification from durable integration events, uses an outbox for the latter, explains why chained transaction managers are best-effort, and keeps listeners idempotent. See also D27.

### S22 — One transaction around two million rows

**Scenario.** A monthly billing job is a single `@Transactional` method that reads 2 million accounts, computes charges and writes them. It runs for 3 hours, blocks vacuum, makes replicas lag, and when it fails at 95% it rolls everything back and starts again. Online traffic slows while it runs.

**Ask.** Redesign the job for bounded transactions, restartability and controlled load.

**Follow-ups**
1. What does a three-hour transaction cost the database?
2. How do you choose chunk size and commit interval?
3. How do you make the job restartable and each chunk idempotent?
4. How do you parallelise without lock contention or overload?
5. What does Spring Batch give you here, and what does it not?

**Senior answer:** processes in chunks with separate transactions.
**Staff answer:** designs keyset-driven chunks with checkpoints, idempotent writes, throttling tied to database health, partitioned parallelism, and a reconciliation step at the end.

---

## Spring Security, OAuth2/OIDC and zero trust

### S23 — The identity provider rotated its keys and every service returned 401

**Scenario.** Sixty resource servers validate JWTs locally with keys from the identity provider's JWKS endpoint. At 02:10 the provider rotated signing keys; at the same time its JWKS endpoint was slow. For 18 minutes services returned 401 for valid tokens, and some pods that restarted could not start at all.

**Ask.** Explain how local JWT validation depends on the provider and make it resilient.

**Follow-ups**
1. How does a resource server find the right key, and what happens on an unknown key ID?
2. How should the key set be cached and refreshed?
3. What should rotation look like on the provider side?
4. What exactly must be validated in a token besides the signature?
5. Should startup depend on the provider being reachable?

**Senior answer:** caches the JWKS and refreshes on unknown key ID.
**Staff answer:** designs overlapping-key rotation, bounded and rate-limited refresh, timeouts on the JWKS call, lazy issuer discovery, full claim validation (issuer, audience, expiry, clock skew), and a rotation rehearsal.

### S24 — A stolen token stays valid for twenty-four hours

**Scenario.** Access tokens are JWTs with a 24-hour lifetime, validated locally. A laptop was stolen; the user "logged out everywhere" but the attacker kept calling APIs until the token expired. The security team demands immediate revocation; the platform team does not want a network call per request.

**Ask.** Design token lifetime and revocation that satisfies both.

**Follow-ups**
1. What are the trade-offs between self-contained tokens and opaque tokens with introspection?
2. How do short-lived access tokens with refresh-token rotation work, and what does reuse detection do?
3. How would you implement a revocation list efficiently?
4. Which operations justify an online check regardless?
5. How do sessions, tokens and logout relate in OIDC?

**Senior answer:** shortens token lifetime and adds refresh tokens.
**Staff answer:** sets lifetimes by risk, adds rotation with reuse detection, a compact pushed denylist or per-user "not-before" for emergencies, step-up checks for sensitive operations, and states the residual exposure window.

### S25 — One platform, four kinds of client

**Scenario.** You are designing authentication for a browser single-page application, iOS/Android apps, internal service-to-service calls and third-party partner integrations. The current SPA stores tokens in `localStorage` and uses the implicit flow; partners share one API key.

**Ask.** Choose the OAuth2/OIDC flow and token handling for each client and justify it.

**Follow-ups**
1. Why is the implicit flow no longer recommended, and what does PKCE protect against?
2. Where should a browser application keep tokens, and what is the backend-for-frontend pattern?
3. What do mobile apps need?
4. How should services authenticate to each other?
5. How do you scope and rotate partner credentials?

**Senior answer:** authorisation code with PKCE for users, client credentials for services.
**Staff answer:** matches flows to client trust level, removes tokens from the browser with a BFF and secure cookies, uses workload identity for services, per-partner clients with scopes and rotation, and plans the migration without a flag day.

### S26 — Passing the user's token down the chain

**Scenario.** Service A receives a user token and forwards it to B, which forwards it to C and to an external partner API. The token has broad scopes and audience `*`. A bug in C let a low-privilege user trigger an admin action in B, and a partner's logs now contain user tokens.

**Ask.** Explain the risks of token relay and design propagation of identity across services.

**Follow-ups**
1. What is the confused-deputy problem here?
2. What is the audience claim for, and how should resource servers use it?
3. How does token exchange work, and what does the exchanged token contain?
4. When should a service act as itself rather than as the user?
5. How do you carry user context for authorisation and audit without the original token?

**Senior answer:** restricts audiences and scopes, never sends tokens outside.
**Staff answer:** uses audience-bound tokens and token exchange for downscoping, distinguishes delegation from impersonation, separates service identity from user context, and enforces authorisation at each hop.

### S27 — "Everything inside the VPC is trusted"

**Scenario.** An attacker exploited an SSRF bug in one internal service and, from there, called 30 other services that accept any request from inside the network without authentication. The board asks for "zero trust" within two quarters. There are 250 services, most on Spring Boot, running on Kubernetes.

**Ask.** Define what zero trust means concretely for service-to-service calls and plan the rollout.

**Follow-ups**
1. What gives a workload an identity, and how is it verified?
2. Mutual TLS in the mesh versus tokens in the application: what does each prove?
3. Where is authorisation policy defined and enforced?
4. How do you roll out without breaking 250 services?
5. What is still exposed after all of this?

**Senior answer:** adds mTLS and service authentication.
**Staff answer:** separates workload identity, transport security and per-request authorisation; uses permissive-then-strict rollout with observation; centralises policy with local enforcement; and addresses egress control and the SSRF class itself.

### S28 — Changing the ID in the URL showed another tenant's invoice

**Scenario.** `GET /invoices/{id}` checks that the caller is authenticated and has role `BILLING_VIEWER`, then loads the invoice by ID. A customer discovered that incrementing the ID returns other tenants' invoices. There are 400 endpoints and nobody is sure how many have the same flaw.

**Ask.** Fix the class of bug, not the endpoint.

**Follow-ups**
1. Why are role checks insufficient?
2. Where should object-level authorisation be enforced: controller, service, repository, database?
3. How do method security expressions and data-layer filters compare?
4. How do you audit 400 endpoints?
5. Do unguessable IDs solve it?

**Senior answer:** adds ownership checks and tenant filters to queries.
**Staff answer:** enforces tenant scoping by default in the data layer (filters or row-level security) with explicit opt-out, adds object-level checks for sharing rules, builds automated cross-tenant tests, and treats it as a reportable incident.

### S29 — "We use JWTs, so CSRF is disabled"

**Scenario.** A team moved the JWT from the `Authorization` header into a cookie "for security" and kept `csrf.disable()` from a tutorial. CORS is configured with `allowedOrigins("*")` and credentials allowed did not work, so someone reflected the request's `Origin` header instead. A penetration test demonstrates a cross-site state-changing request.

**Ask.** Explain the attack and configure this correctly.

**Follow-ups**
1. When is CSRF protection required, and when is it not?
2. What do `SameSite`, `HttpOnly` and `Secure` each protect against?
3. What does CORS protect, and what does it not?
4. Why is reflecting the origin dangerous?
5. How do XSS and CSRF defences interact in the choice of token storage?

**Senior answer:** enables CSRF protection for cookie auth and fixes CORS to an allow-list.
**Staff answer:** reasons from the browser's ambient-authority model, combines `SameSite` with CSRF tokens, sets an explicit origin allow-list, explains the storage trade-off, and puts the secure configuration into shared defaults.

### S30 — After the Spring Boot 3 upgrade, an admin endpoint was public

**Scenario.** A service moved from Boot 2.7 to 3.x (Spring Security 5 to 6, `javax` to `jakarta`). Tests passed. Two weeks later a scan found `/admin/users/` (with a trailing slash) reachable without authentication, and a custom filter was no longer applied to error dispatches.

**Ask.** Explain how an upgrade changed the security posture silently, and how to run such upgrades safely.

**Follow-ups**
1. What changed in request matching and trailing-slash handling?
2. What changed in the configuration model and in defaults for authorisation of dispatch types?
3. Why did the tests not catch it?
4. What should the authorisation rules' default be?
5. How do you upgrade 150 services with confidence?

**Senior answer:** fixes the matchers and adds tests for the endpoint.
**Staff answer:** uses deny-by-default with explicit public paths, tests security as a matrix of route × role generated from the mappings, reads migration guides for behavioural changes, and automates the upgrade with recipes plus security regression scans.

---

## Spring Cloud

### S31 — The gateway's latency climbs until it stops

**Scenario.** A Spring Cloud Gateway instance (4 cores) handles 6,000 req/s. After a custom global filter was added to validate API keys against a database through JDBC, p99 rose from 20 ms to 3 s and the gateway periodically stops accepting connections. CPU is low. Another filter reads the whole request body to log it.

**Ask.** Explain what happened to the event loop and fix both filters.

**Follow-ups**
1. How many threads serve requests in a reactive gateway, and what does one blocking call do?
2. How do you detect blocking calls?
3. How should the API-key check be implemented?
4. What does reading the body cost, and what are the limits to set?
5. Which timeouts and connection-pool settings matter on the gateway's client side?

**Senior answer:** removes the blocking call or moves it off the event loop.
**Staff answer:** explains event-loop starvation with numbers, uses a non-blocking cached lookup, bounds body buffering, sets per-route timeouts and pool limits, and adds blocking detection in tests.

### S32 — The config server was down, so nothing could start

**Scenario.** During a node failure, pods rescheduled while the Spring Cloud Config Server was unavailable for six minutes. None of the 120 services could start. On another day, a config push triggered a bus refresh; 2,000 pods refreshed at once, recreated their connection pools together and the database rejected connections.

**Ask.** Remove configuration as a single point of failure and make refresh safe.

**Follow-ups**
1. What are the options when the config source is unreachable at startup?
2. What does a refresh actually do to refresh-scoped beans and their resources?
3. How do you roll out a config change progressively?
4. Where should secrets live, and how are they rotated?
5. Runtime-refreshable config versus immutable config with redeploys: which do you prefer and when?

**Senior answer:** enables fail-fast with retry and makes the config server highly available.
**Staff answer:** caches last-known-good config locally, treats config changes as deployments with canarying and validation, limits what is refreshable, staggers refresh, and separates secrets with their own lifecycle.

### S33 — Calls keep going to instances that died ninety seconds ago

**Scenario.** Services register with Eureka and use client-side load balancing. After pods are terminated, callers keep sending requests to them for up to 90 s. During a network blip, Eureka entered self-preservation and kept hundreds of dead instances listed. The platform runs on Kubernetes.

**Ask.** Explain where the staleness comes from and decide what the discovery architecture should be.

**Follow-ups**
1. Add up the caches and intervals between an instance dying and a caller noticing.
2. What is self-preservation for, and what does it cost?
3. How does Kubernetes-native discovery compare?
4. How do retries and health-aware load balancing cover the gap?
5. How do you migrate off a registry without a flag day?

**Senior answer:** tunes heartbeat and cache intervals and deregisters on shutdown.
**Staff answer:** shows the compounded delay, pairs discovery with outlier detection and retries, evaluates platform-native discovery or a mesh, and plans a dual-registration migration.

### S34 — Retry, circuit breaker and time limiter, in the wrong order

**Scenario.** A method is annotated with Resilience4j `@Retry`, `@CircuitBreaker`, `@TimeLimiter` and `@Bulkhead` plus a fallback. In an incident: retries continued while the breaker was open, calls that timed out kept running in the background, the fallback returned empty data that was then cached, and the breaker never opened for a dependency that failed 100% of the time at 3 req/min.

**Ask.** Explain each behaviour from the configuration and correct it.

**Follow-ups**
1. In what order do the aspects wrap the call, and what order do you want?
2. Why does a timed-out call keep running, and how do you really cancel it?
3. Which exceptions should count as failures and be retried?
4. How do the sliding window and minimum-calls settings explain the breaker that never opened?
5. What is a safe fallback?

**Senior answer:** fixes aspect order and tunes thresholds.
**Staff answer:** composes policies deliberately (retry outside the breaker, timeouts on the client itself), classifies errors, sets breaker windows for low-volume calls, makes fallbacks explicit about degradation, and tests with fault injection. See also N21–N25.

### S35 — A slow listener, endless rebalances and one poison message

**Scenario.** A Spring Kafka listener calls an external API per record. When the API slowed, the group began rebalancing continuously and lag reached 4 million. Later, a malformed record made the listener throw on every attempt; the partition stopped for six hours. Raising listener concurrency to 30 on a 12-partition topic changed nothing.

**Ask.** Explain each and design the consumer.

**Follow-ups**
1. What triggers a rebalance when processing is slow, and which settings relate?
2. How do you handle deserialisation and processing failures without blocking the partition?
3. What are the ordering consequences of retry topics and dead-letter topics?
4. What actually bounds consumer parallelism?
5. Which commit and acknowledgement mode do you choose, and what does it guarantee?

**Senior answer:** tunes poll settings, adds an error handler with a dead-letter topic.
**Staff answer:** relates poll interval to batch size and processing time, uses error-handling deserialisers and bounded retries with back-off, states the ordering trade-off of non-blocking retries, scales by partitions, and makes processing idempotent.

---

## REST API design and idempotency

### S36 — Implementing idempotency keys for `POST /payments`

**Scenario.** Mobile clients retry `POST /payments` on timeouts. You are asked to implement an `Idempotency-Key` header in a Spring service running on 40 pods. The first version stores the key in Redis after processing; in tests, two concurrent requests with the same key both charge, and a retry with the same key but a different amount returns the first response.

**Ask.** Design the mechanism end to end.

**Follow-ups**
1. Where in the request lifecycle is the key recorded, and in which store?
2. What does a concurrent duplicate receive while the first is in flight?
3. How do you detect key reuse with a different payload?
4. Which responses are stored and replayed, and for how long?
5. What happens if the pod dies midway?

**Senior answer:** inserts the key under a unique constraint before processing and replays the stored response.
**Staff answer:** records the key atomically with the business transaction, defines in-progress semantics (409 or wait), fingerprints the request, handles crash recovery, scopes keys per client, and documents the contract. See also D31.

### S37 — Removing one field broke three partners

**Scenario.** A "cleanup" release removed a deprecated field from a JSON response and changed an enum value's spelling. Three partner integrations failed in production. There is no versioning scheme, no record of which clients use which fields, and the team now proposes `/v2` for every change.

**Ask.** Define a compatibility and versioning policy that prevents this without freezing the API.

**Follow-ups**
1. What is a breaking change, including the non-obvious ones?
2. Compare URI, header and media-type versioning.
3. How do you learn what clients actually use?
4. What does a deprecation process look like?
5. How do you test compatibility automatically?

**Senior answer:** versions the API and announces deprecations.
**Staff answer:** prefers additive evolution with tolerant readers, reserves versions for real breaks, measures field usage, sets deprecation timelines with headers and outreach, and enforces compatibility with schema diffing and consumer-driven contracts.

### S38 — A four-minute request behind a sixty-second gateway

**Scenario.** `POST /reports` generates a report synchronously and takes up to four minutes. The gateway times out at 60 s; clients retry; each retry starts another generation; the service melts under duplicate work.

**Ask.** Redesign this as a long-running operation.

**Follow-ups**
1. What does the API look like (status codes, resources, headers)?
2. Polling, webhooks or server-sent events for completion: how do you choose?
3. How do you make creation idempotent and deduplicate identical requests?
4. How are cancellation, expiry and failure represented?
5. Where does the work run, and how is it protected from overload?

**Senior answer:** returns 202 with a status URL and processes asynchronously.
**Staff answer:** models the job as a resource with a state machine, makes submission idempotent, gives clients polling guidance (`Retry-After`), runs work on a queue with concurrency limits and priorities, and defines retention and security of results.

### S39 — Two editors, one record, last save wins

**Scenario.** Two support agents open the same customer record. Each changes a different field and saves with `PUT`. The second save silently overwrites the first. A switch to `PATCH` helped until two agents edited the same nested address object.

**Ask.** Design concurrency control for the HTTP API.

**Follow-ups**
1. How do `ETag` and conditional requests work, and which status codes apply?
2. What is the difference between strong and weak validators here?
3. JSON Merge Patch versus JSON Patch: what are the semantics and pitfalls?
4. How does the ETag map to the persistence layer?
5. What should the client do on conflict?

**Senior answer:** uses `ETag` with `If-Match` and returns 412 on mismatch.
**Staff answer:** requires preconditions (428), ties validators to entity versions, chooses patch semantics deliberately, designs conflict responses that allow merge, and considers field-level versus resource-level granularity.

### S40 — A bulk endpoint where 3 of 500 items fail

**Scenario.** `POST /orders/bulk` accepts up to 500 orders. Today any failure returns 400 and discards everything; clients then retry the whole batch and create duplicates of those that had succeeded in an earlier partially applied attempt. Error bodies differ per endpoint, and clients parse message strings.

**Ask.** Define the bulk contract and the error model.

**Follow-ups**
1. All-or-nothing versus partial success: how do you decide, and what status code do you return?
2. How do clients correlate results to items and retry safely?
3. What should a standard error body contain?
4. How do limits, rate limiting and timeouts apply to bulk calls?
5. When should bulk become an asynchronous job?

**Senior answer:** returns per-item results and uses a standard problem format.
**Staff answer:** chooses atomicity by business meaning, requires per-item idempotency keys, uses machine-readable problem details with stable codes, bounds batch cost, and moves large batches to asynchronous processing. See also S38.
