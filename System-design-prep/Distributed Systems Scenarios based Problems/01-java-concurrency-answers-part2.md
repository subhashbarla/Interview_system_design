# 01 — Answers, Part 2: Modern Java & Concurrency (J11–J20)

Staff-level reference answers for `01-java-concurrency-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## J11 — Tenant context leaks between requests

### The 60-second answer

A `ThreadLocal` is scoped to a thread, and the thing we need scoped is a request. Those two lifetimes only coincide when one thread serves exactly one request from start to finish and somebody clears the slot afterwards. Every hand-off (`@Async`, `parallelStream()`, any executor) breaks the coincidence: the worker thread either has no value (fails closed, which is annoying but safe) or has a value left behind by an earlier task (fails open, which is a cross-tenant data leak). `InheritableThreadLocal` converted the safe failure into the unsafe one, because a pooled worker copies the creating thread's tenant once, at thread construction, and keeps it for life. I treat this as a security-incident class, not a bug: (1) stop the bleeding by reverting the inheritable change and making a missing tenant a hard error, (2) replace the mutable thread-scoped slot with an immutable, lexically bounded binding (`ScopedValue`, final in JDK 25) and make every hand-off go through one sanctioned capture-and-rebind wrapper, and (3) add enforcement in the database (row-level security keyed on a transaction-local setting) so that a propagation bug produces an error or an empty result, never another tenant's rows.

### Mechanism from first principles

A `ThreadLocal<T>` is a key into a per-thread hash map (`Thread.threadLocals`, a `ThreadLocalMap`). `set` writes into the current thread's map; `get` reads from it. Nothing in the JDK knows what a "request" is, so nothing removes the entry when the request ends. The value lives until someone calls `remove()` or the thread dies. Pool threads do not die.

There are four distinct leak paths in this scenario. They need to be separated because each has a different fix.

```
Path A — filter does not clear (or clears outside finally)
  http-nio-7:  [req1 tenant=A: set(A) ... exception ... no remove()]
  http-nio-7:  [req2 unauthenticated path, filter skipped]  get() -> A      LEAK

Path B — @Async executor (worker never ran the filter)
  http-nio-7:  [req tenant=B: set(B)] --submit--> task-3
  task-3:      earlier task did set(A) "to make it work" and never removed it
  task-3:      [task for B]  get() -> A                                     LEAK
               (if nobody had ever set it: get() -> null -> NPE, fails closed)

Path C — parallelStream()
  http-nio-7 (caller, tenant=B) processes ~1/N of the elements          -> B  correct
  ForkJoinPool.commonPool-worker-1..N-1 process the rest                -> null or stale
  Result: the same request is partly right and partly wrong; intermittent by construction.

Path D — InheritableThreadLocal + pool
  req tenant=A on http-nio-2 submits the first task -> pool creates task-1
       Thread constructor copies parent's inheritable map: task-1 = A (forever)
  req tenant=B submits a task -> runs on existing task-1 -> get() -> A      LEAK
```

Path C deserves a number. On an 8-CPU pod the common pool has parallelism 7 (processors minus one) and the calling thread also participates, so roughly seven-eighths of the elements run on threads that never saw the filter. The bug is not rare; it was hidden because those workers usually held `null`, the code threw, and somebody "fixed" the exception by setting the tenant inside the task without clearing it. That fix is what created the stale values in Path B.

Path D is why the `InheritableThreadLocal` change made things worse. Inheritance happens exactly once, in the `Thread` constructor, by copying the parent's inheritable map into the child. With thread-per-task that is a correct model: the child's lifetime is nested in the parent's. With a pool it is wrong in two ways: the "parent" is whichever request happened to trigger the creation of that worker, and the copy is never refreshed. Before the change, a worker without context returned `null` and the request failed. After it, every worker has a valid-looking tenant, so every query succeeds, and with T tenants of equal traffic a task has a (T−1)/T chance of running as somebody else. The failure mode changed from "500 error" to "silent wrong answer".

The root cause, stated once: `ThreadLocal` gives **unbounded lifetime** (until removed), **unconstrained mutability** (anyone can `set` at any depth of the call stack), and **no defined inheritance** across executors. Tenant identity needs the opposite: bounded to one unit of work, immutable inside it, and explicitly transferred at every hand-off.

### Diagnosis

Work in this order; the first two steps can be done on the day of the incident.

1. **Establish the blast radius from data, not from code.** The authenticated principal (token claim) is ground truth. Add, at the repository boundary, a comparison between the tenant in context and the tenant in the verified token carried explicitly on the request object, and emit a counter and a log line when they differ:

```
WARN  TenantGuard - context/principal mismatch ctx=7f3a… principal=c41e… thread=task-3 op=InvoiceRepository.findOpen
metric: tenant_context_mismatch_total{entry="async",thread_pool="task"}  > 0
```

   Any non-zero value is a paging alert. Query access logs and database audit logs (statement tagged with tenant and request id) for the incident windows to enumerate affected customers; this is a disclosure obligation, so legal and security are in the loop from the start.

2. **Inventory every hand-off.** A request leaves its thread in a finite number of ways; grep for all of them:

```bash
grep -rnE "@Async|parallelStream\(\)|\.parallel\(\)|supplyAsync|runAsync|CompletableFuture|ExecutorService|\
@Scheduled|@KafkaListener|@EventListener|TransactionalEventListener|startAsync|DeferredResult|Mono\.|Flux\." src/main/java
grep -rnE "ThreadLocal|InheritableThreadLocal|MDC\.put" src/main/java
```

   For each hit, answer: which thread runs it, who sets the tenant there, who clears it.

3. **Reproduce deterministically.** Configure the `@Async` executor with one thread, send a request as tenant A that triggers an async task, then a request as tenant B, and assert on the tenant the second task observes. With pool size 1, Path B and Path D reproduce on the second request every time.

4. **Confirm Path D in a heap dump** (staging): find the pool's `Thread` objects and inspect `inheritableThreadLocals`. The entry for the tenant holder contains a tenant unrelated to anything the thread is currently doing. In Eclipse MAT, OQL such as `SELECT t.name, t.inheritableThreadLocals FROM java.lang.Thread t WHERE t.name.toString() LIKE "task-.*"` gets you to the map.

5. **Check the filter.** Is `remove()` in a `finally`? Does the filter run for every dispatcher type (`REQUEST`, `ASYNC`, `ERROR`)? Is there any path (health checks, internal endpoints) that skips it and then reaches a repository?

### Fix

**Immediate mitigation (same day).**

- Revert `InheritableThreadLocal` to `ThreadLocal`. This restores fail-closed behaviour on unpropagated paths.
- Make the accessor throw when the tenant is absent. A `null` tenant must never turn into "no filter" in a query.
- Put `remove()` in a `finally` in the filter, and install a `TaskDecorator` that sets the tenant before the task and **restores the previous value** afterwards (restore, not just clear, so nested use is correct).
- Replace `parallelStream()` on request paths with a sequential stream. It is almost never a real win for I/O-bound work (see J30).

**Durable fix, part 1: bounded, immutable context.**

```java
public final class TenantContext {
    public record Tenant(UUID id, String region) {}            // immutable value

    private static final ScopedValue<Tenant> CURRENT = ScopedValue.newInstance();

    /** Fails closed: there is no "default tenant". */
    public static Tenant require() {
        return CURRENT.orElseThrow(() ->
            new MissingTenantException("no tenant bound on " + Thread.currentThread()));
    }

    public static void runAs(Tenant t, Runnable op) {
        ScopedValue.where(CURRENT, Objects.requireNonNull(t)).run(op);
    }

    public static <R, X extends Throwable> R callAs(
            Tenant t, ScopedValue.CallableOp<? extends R, X> op) throws X {
        return ScopedValue.where(CURRENT, Objects.requireNonNull(t)).call(op);
    }

    /** The only sanctioned way to cross an executor boundary. Captures on the submitting thread. */
    public static Runnable capture(Runnable task) {
        Tenant t = require();
        return () -> runAs(t, task);
    }
}
```

The servlet filter binds for exactly the duration of the downstream chain. There is nothing to clear: when `call` returns or throws, the binding is gone.

```java
@Override
public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain)
        throws IOException, ServletException {
    Tenant tenant = authenticator.tenantOf((HttpServletRequest) req);  // from the verified token
    try {
        TenantContext.<Void, Exception>callAs(tenant, () -> {
            chain.doFilter(req, res);
            return null;
        });
    } catch (IOException | ServletException | RuntimeException e) {
        throw e;
    } catch (Exception e) {
        throw new ServletException(e);
    }
}
```

Hand-offs. Spring calls `TaskDecorator.decorate` on the submitting thread, which is where the capture must happen:

```java
@Bean
TaskDecorator tenantTaskDecorator() {
    return TenantContext::capture;        // throws at submit time if there is no tenant: fail closed, early
}
```

Fan-out inside a request uses a `StructuredTaskScope` (preview API in JDK 25, needs `--enable-preview`; see J09/J10 for the ship decision). Subtasks inherit the binding with no wrapper:

```java
try (var scope = StructuredTaskScope.open()) {                 // all must succeed
    var invoices = scope.fork(() -> invoiceRepo.findOpen());   // TenantContext.require() works here
    var usage    = scope.fork(() -> usageClient.currentMonth());
    scope.join();
    return new Dashboard(invoices.get(), usage.get());
}
```

Entry points that are not HTTP requests (Kafka listeners, `@Scheduled` jobs, async servlet continuations) have no ambient tenant and must bind explicitly from the message or job definition: `TenantContext.runAs(tenantFrom(record), () -> handle(record))`.

**Durable fix, part 2: the database refuses to leak** (PostgreSQL shown).

```sql
ALTER TABLE invoice ENABLE ROW LEVEL SECURITY;
ALTER TABLE invoice FORCE  ROW LEVEL SECURITY;     -- also applies to the table owner

CREATE POLICY tenant_isolation ON invoice
    USING      (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);
-- the application role is not a superuser, not the owner, and has no BYPASSRLS
```

```java
// Runs as the first statement of every transaction (transaction-manager hook).
try (var ps = connection.prepareStatement("SELECT set_config('app.tenant_id', ?, true)")) {
    ps.setString(1, TenantContext.require().id().toString());   // third arg true = transaction-local
    ps.execute();
}
```

`set_config(..., true)` has `SET LOCAL` semantics: the value disappears at commit or rollback, so it cannot leak through the connection pool. If the hook is skipped, `current_setting('app.tenant_id')` raises an error because the setting is undefined, and the query fails instead of returning rows.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `ThreadLocal` + `finally` + task decorator | Works on any JDK, small diff | Correctness depends on every hand-off being wrapped; mutable; one missed executor is a leak | Immediate mitigation; JDK below 25 |
| `ScopedValue` + capture wrapper | Bounded lifetime, no `set`, unbound means exception, cheap inheritance in structured scopes | Final only in JDK 25; libraries that read thread-locals (MDC, tracing) still need a bridge | Default on JDK 25+ |
| Pass `Tenant` as an explicit parameter | No hidden state at all; compiler-checked | Invasive signatures; third-party callbacks cannot carry it | Core domain and repository APIs; highest-risk paths |
| Row-level security in the database | Independent enforcement; a propagation bug becomes an error | Policy overhead per query, needs `tenant_id` leading the indexes, operational care for migrations and admin jobs | Always, for shared-schema multi-tenancy |
| Schema or database per tenant | Strongest isolation, per-tenant backup and restore | Connection-pool multiplication, migration fan-out, cost at thousands of tenants | Few large tenants, regulatory isolation |

What I would not do: keep `InheritableThreadLocal` with a "refresh on each task" patch. It keeps the unsafe default (a stale but valid tenant) and relies on every executor in every library applying the patch.

### How the fix itself can fail

- **An unwrapped executor.** With `ScopedValue` this now fails closed (`MissingTenantException`), which is the point, but it is still an outage. Guardrail: an ArchUnit or Error Prone rule that forbids `Executors.*`, `CompletableFuture.supplyAsync` without the platform executor, and `parallelStream()` in request-path packages; plus a platform `ExecutorService` bean that wraps on `submit`.
- **Async servlet and reactive continuations.** The binding ends when `doFilter` returns. A `DeferredResult` or `startAsync` callback that runs later is unbound. That is correct behaviour; the callback must rebind from a captured value.
- **Structure violations.** Forking in a `StructuredTaskScope` after rebinding scoped values inside the scope, or closing scopes out of order, throws `StructureViolationException`. Open the scope inside the binding and do not rebind between `open` and `fork`.
- **Mutable payload.** `ScopedValue` makes the binding immutable, not the object. Bind a record of immutable fields, never a mutable "context map".
- **Row-level security bypass.** Table owners (without `FORCE`), superusers and roles with `BYPASSRLS` skip policies. Session-level `SET` (instead of transaction-local) leaks through a pool. Guardrail: an integration test that connects as the application role, sets tenant A, and asserts zero rows of tenant B for every table that has a `tenant_id` column; a migration lint that rejects a new tenant table without a policy.
- **Caches.** A second-level cache or Redis key without the tenant in it bypasses all of the above. Every cache key is prefixed with the tenant by the cache wrapper, not by the caller.
- **Cross-tenant jobs.** Billing or analytics legitimately read across tenants. Give them a separate role and a separate, audited code path rather than a "tenant = *" escape hatch in the main one.

### Follow-ups

**1.** `InheritableThreadLocal` copies the parent's values in the `Thread` constructor and never again. In a pool, the parent is whichever request thread caused the worker to be created, and the worker then serves thousands of unrelated tasks with that first tenant. Two things got worse. Coverage: before, unpropagated paths saw `null`; after, they see a real tenant, so code that previously threw now runs. Detectability: a `NullPointerException` shows up in error rates within minutes; a valid-but-wrong tenant produces correct-looking 200 responses and is found by a customer. There is also a memory effect: each new thread copies the map, and the inherited value is pinned for the life of the worker. The lesson is that inheritance is only sound when the child's lifetime is nested inside the parent's, which is exactly the property structured concurrency enforces and a pool violates.

**2.** Lifetime: a `ScopedValue` is bound for the dynamic extent of one `run`/`call` and reverts automatically on normal or exceptional exit; there is no `remove()` to forget and no way for the value to outlive the operation. Mutability: there is no `set`. Code deeper in the call stack can only rebind for its own nested scope (`ScopedValue.where(K, v2).run(...)`), and the outer binding is restored when that nested scope ends, so a callee cannot change what its caller sees. Absence is explicit: `get()` on an unbound value throws `NoSuchElementException`, and `isBound()`/`orElseThrow` let you choose the failure. Cost model: bindings are held in an immutable structure referenced from the thread, so inheriting them into a child is a pointer copy rather than a map copy, which matters with many short-lived virtual threads (see J03).

**3.** When a `StructuredTaskScope` is opened it captures the owner thread's current scoped-value bindings; every thread created by `fork` starts with those bindings. This is safe because the scope guarantees that all subtasks finish before the owner leaves the scope, so the child can never observe a binding after the parent's `run` has ended. `fork` verifies that the bindings in effect are the ones captured at open, and throws `StructureViolationException` otherwise. A plain `ExecutorService` gets nothing: its threads are not children of the submitter in any lifetime sense, so there is no inheritance, and `get()` there throws. For those you capture the value on the submitting thread and rebind inside the task (the `capture` wrapper above). I consider "unbound in a plain executor" a feature: the dangerous default has been replaced by a loud one.

**4.** Tenant, logging Mapped Diagnostic Context (MDC), trace context and the request deadline are the same problem: request-scoped data that must follow the work. The unified approach is one immutable `RequestContext` record (tenant, principal, trace/span ids, deadline), one binding at each entry point, and one capture-and-restore mechanism at each hand-off. Libraries that still read thread-locals (SLF4J MDC, OpenTelemetry's default context storage) are bridged in that same wrapper: on entering the task, populate MDC and make the OpenTelemetry context current from the captured record, and restore the previous state in `finally`. In Spring this is what the Micrometer context-propagation library and `ContextPropagatingTaskDecorator` do for registered thread-locals; whether your version can propagate a `ScopedValue` directly needs checking, so I would bridge explicitly rather than assume it. The rule that makes it hold: teams do not create executors; they inject the platform one, which already wraps.

**5.** Assume the application layer will get it wrong again and make the data layer independently correct. In order of strength: (a) row-level security with a transaction-local tenant setting, as above, on every tenant table, enforced for the owner too; (b) the application role has no ability to bypass it, and administrative access uses a different role; (c) composite keys and foreign keys include `tenant_id` so a row cannot reference another tenant's row; (d) ORM-level tenant discriminators (for example Hibernate's `@TenantId`) as a convenience layer, never as the only layer; (e) tenant-prefixed cache keys and object-store paths, with per-tenant encryption keys for the most sensitive data so that a leaked blob is unreadable; (f) a continuous isolation test in production using two synthetic canary tenants that query each other's identifiers and alert on any hit. The principle is that the tenant predicate is applied by something that does not share a failure mode with the context propagation.

### What a weak answer misses

- Treats it as "forgot to clear the thread-local" and never asks why the unsafe value is valid-looking; the important property is fail-closed versus fail-open.
- Does not separate the four paths, so fixes the filter and leaves `parallelStream()` and scheduled or message-driven entry points untouched.
- Presents `ScopedValue` as a faster `ThreadLocal` rather than a change in lifetime and mutability, and assumes it propagates into ordinary executors.
- Has no data-layer enforcement and no isolation test, so the next propagation bug is again a disclosure.
- Skips the incident handling: enumerating affected tenants from audit data and notifying them.

Related: J03 (thread-locals as caches versus context under virtual threads), J07 (thread identity and MDC when threads are not reused), J09 and J10 (structured concurrency and the preview-API decision), J13 (deadline as scoped context), J30 (what `parallelStream()` runs on).

---

## J12 — Hedged reads that will not die

### The 60-second answer

Hedging is supposed to cost a few percent of extra load: send one request, and only if it is slower than, say, the 95th percentile, send a second copy to a different replica and take whichever answers first. Load of 2.1× says two things are wrong. First, the hedge is being sent immediately (or the delay is far too short), so nearly every request is duplicated. Second, "cancel" is only cancelling the Java-side wait: the thread or future is abandoned, but the database session keeps executing the query to completion and keeps its connection. The design that works has four parts: a hedge delay taken from the live latency distribution, a hedge budget that caps hedges at a fixed fraction of traffic so hedging cannot amplify an overload, real cancellation that reaches the server (`Statement.cancel()` for JDBC, stream reset for HTTP/2) backed by a server-side statement timeout, and a rule that only idempotent, cheap reads are eligible. Structured concurrency gives the "first success wins, nothing outlives the request" shape, but it delivers cancellation as a thread interrupt, and an interrupt alone does not stop a query.

### Mechanism from first principles

**Why 2.1× and not 1.05×.** Let `d` be the hedge delay and `F(t)` the latency distribution. A hedge is sent for the fraction of requests still running at `d`, which is `1 − F(d)`. With `d` = p95, that is 5%, so replicas see 1.05× the queries. With `d` = 0 it is 100%, so 2.0×. The remaining 0.1× is the usual multiplier on top: retries and timeouts apply to each copy, and during slow periods both copies time out and both are retried.

Even with a correct delay, the load is only 1.05× if the loser stops consuming resources. If the loser runs to completion, each hedged request costs two full executions, and worse, the slow copy (the one that was already in the tail) holds a replica connection for its whole duration.

**What "cancelled" means at each layer.**

```
 App thread           JDBC driver            TCP                PostgreSQL backend
 ----------           -----------            ---                ------------------
 future.cancel(true)
   or interrupt  -->  thread is blocked in
                      socket read
                        platform thread: read is not interruptible; flag set, nothing happens
                        virtual thread:  read is interruptible; the socket is CLOSED
                                             FIN/RST -->        backend is executing the plan and is
                                                                not reading the socket; it finds out
                                                                when it next writes to or checks the
                                                                client, possibly seconds later
 Statement.cancel() (from another thread)
                 -->  opens a second connection, sends CancelRequest(pid, secret key)
                                             -->                postmaster signals the backend,
                                                                query aborts at next interrupt check
                 <--  original call fails with SQLSTATE 57014 (query_canceled)
                      connection is still healthy and goes back to the pool
```

So there are three outcomes for the loser, and only one is good: (a) nothing happens and the query finishes; (b) the client socket is torn down, which frees the client but leaves the server working and costs a new connection (TCP, TLS, authentication) for the pool; (c) a protocol-level cancel stops the server-side work and preserves the connection.

**What hedging buys when it is right.** Assume p50 = 5 ms, p80 = 12 ms, p95 = 20 ms, p99 = 200 ms, and that the two replicas are independent. A request exceeds time `T` only if the primary exceeds `T` and the hedge, sent at 20 ms, exceeds `T − 20`. For `T` = 200 ms: 0.01 × P(latency > 180 ms) ≈ 0.01 × 0.011 ≈ 0.0001. The new p99 is where 0.05 × P(hedge > T − 20) = 0.01, i.e. P(hedge > T − 20) = 0.2, so `T` ≈ 20 + p80 = 32 ms. A 200 ms p99 becomes about 32 ms for 5% more queries. The independence assumption is the weak point: if the query is slow because it is inherently expensive, or both replicas share a noisy disk, the hedge is slow too and you have only added load.

**Why it destabilises without a budget.** The hedge fraction is `1 − F(d)`. If `d` is a fixed number and the replicas slow down, `F(d)` falls, more requests hedge, load rises, latency rises further. That is a positive feedback loop: at the moment the replicas are least able to take extra work, hedging sends the most.

### Diagnosis

1. **Measure the hedge rate.** `hedges_sent_total / requests_total` per query class. Expected ≈ 0.05 for a p95 delay. If it is ≈ 1.0, the delay is zero or mis-configured (a common bug: delay in the wrong unit, or hedge fired by `allOf`/`anyOf` on two eagerly started futures).
2. **Check what the losers are doing on the database.**

```sql
SELECT pid, state, wait_event_type, wait_event, now() - query_start AS running, left(query, 60)
FROM   pg_stat_activity
WHERE  application_name = 'feed-read' AND state = 'active'
ORDER  BY running DESC;
```

   Right hypothesis: pairs of identical queries on different replicas, with the older one still `active` long after the request finished. After the fix, cancelled queries show up in the server log as `ERROR: canceling statement due to user request`.
3. **Correlate with traces.** For a hedged request, both spans should end within a few milliseconds of each other, the loser with status "cancelled". If the loser's span is missing an end or ends seconds later, cancellation is not reaching the server.
4. **Pool evidence.** Client side: HikariCP `hikaricp_connections_active` pinned at maximum, `hikaricp_connections_pending` > 0, and a high connection creation rate (broken connections being replaced). Server side: `numbackends` near `max_connections` during incidents.
5. **Does the hedge help at all?** Record which copy won (`hedge_wins_total`) and the latency of hedged requests. If hedges win less than roughly a third of the time they are sent, the slowness is correlated across replicas and hedging is buying little.

### Fix

**Immediate mitigation.** Turn the hedge delay up to the measured p95 (or disable hedging) and add a server-side guard so abandoned queries cannot run forever:

```sql
ALTER ROLE feed_read SET statement_timeout = '2s';
-- PostgreSQL 14+: let a backend notice a vanished client while still executing (verify for your version)
ALTER SYSTEM SET client_connection_check_interval = '1s';
```

**Durable fix.** Delay from live percentiles, a token-bucket hedge budget, and a joiner that cancels the losing statement on the server before the scope interrupts its thread.

```java
/** Hedges may be at most `ratio` of primary requests, with a small burst allowance. */
final class HedgeBudget {
    private final double ratio, maxTokens;
    private double tokens;                                    // guarded by this

    HedgeBudget(double ratio, double maxTokens) { this.ratio = ratio; this.maxTokens = maxTokens; }
    synchronized void onPrimary()     { tokens = Math.min(maxTokens, tokens + ratio); }
    synchronized boolean tryAcquire() { if (tokens < 1.0) return false; tokens -= 1.0; return true; }
}
```

```java
/** First success wins. Losers are cancelled at the server first, then the scope interrupts their threads. */
final class FirstSuccess<T> implements StructuredTaskScope.Joiner<T, T> {
    private final Set<Statement> inFlight = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Subtask<? extends T>> winner = new AtomicReference<>();
    private final Queue<Throwable> failures = new ConcurrentLinkedQueue<>();

    void register(Statement s)   { inFlight.add(s); }
    void unregister(Statement s) { inFlight.remove(s); }

    @Override
    public boolean onComplete(Subtask<? extends T> subtask) {          // runs on the subtask's thread
        if (subtask.state() == Subtask.State.SUCCESS) {
            if (winner.compareAndSet(null, subtask)) cancelInFlight();
            return true;                                               // cancel the scope
        }
        if (!(subtask.exception() instanceof HedgeSkipped)) failures.add(subtask.exception());
        return false;                                                  // keep waiting for the other copy
    }

    void cancelInFlight() {
        for (Statement s : inFlight) {
            try { s.cancel(); } catch (SQLException ignored) { /* already finished */ }
        }
    }

    @Override
    public T result() throws Throwable {
        var w = winner.get();
        if (w != null) return w.get();
        Throwable first = failures.peek();
        throw first != null ? first : new IllegalStateException("no attempt completed");
    }
}
```

```java
<T> T hedgedRead(ReadQuery<T> query, DataSource primary, DataSource other) throws InterruptedException {
    budget.onPrimary();
    Duration delay = latency.percentile(query.kind(), 0.95);          // rolling window, per query class
    var joiner = new FirstSuccess<T>();
    try (var scope = StructuredTaskScope.open(joiner, cf -> cf.withTimeout(deadline.remaining()))) {
        scope.fork(() -> execute(query, primary, joiner));
        scope.fork(() -> {
            Thread.sleep(delay);                                       // interrupted if the primary wins
            if (!budget.tryAcquire()) throw new HedgeSkipped();
            metrics.hedgeSent(query.kind());
            return execute(query, other, joiner);
        });
        return scope.join();                                           // FailedException if both copies fail
    } finally {
        joiner.cancelInFlight();                                       // timeout or caller-interrupt path
    }
}

private <T> T execute(ReadQuery<T> q, DataSource ds, FirstSuccess<T> joiner) throws SQLException {
    try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(q.sql())) {
        q.bind(ps);
        joiner.register(ps);
        try (ResultSet rs = ps.executeQuery()) { return q.map(rs); }
        finally { joiner.unregister(ps); }
    }
}
```

Notes on the code. `StructuredTaskScope` is a preview API in JDK 25; the names above are the JDK 25 ones (JDK 26 renamed some joiner factories and added `Joiner.onTimeout`, so check the version you compile against). `Statement.cancel()` is specified to be called from a different thread than the one executing the statement. The order matters: the joiner cancels on the server inside `onComplete`, before returning `true`, because returning `true` is what triggers the interrupt. On the timeout path the scope has already been cancelled when `finally` runs, so that path relies on the server-side `statement_timeout` as well.

For HTTP dependencies the equivalent of `Statement.cancel()` is resetting the stream: with HTTP/2 or gRPC, cancelling the call sends `RST_STREAM` and the server sees a cancelled context; with HTTP/1.1 the only cancel is closing the connection, which is one reason to prefer HTTP/2 for hedged calls.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Hedge at p95 with a 5% budget | Large p99 reduction for ~5% load | Needs live percentiles and real cancellation | Default for idempotent point reads |
| Hedge at p99 with a 1% budget | Trims only the extreme tail, almost no load | p99 itself barely moves | Replicas already near capacity |
| Immediate duplicate (delay 0) | Best possible latency | 2× load, 2× connections | Almost never; tiny, critical, over-provisioned paths only |
| Client-side timeout and retry | Simple | Latency is timeout + retry; no tail benefit below the timeout | Non-idempotent or expensive operations |
| Fix the tail at the source (replica selection by latency, outlier ejection) | Removes the cause, no extra load | Slower to build; does not cover random stalls (GC, compaction) | Always, alongside hedging |
| Interrupt only, no server cancel | No code | Loser keeps running; on virtual threads the connection is destroyed | Never for database reads |

### How the fix itself can fail

- **Cancel races.** PostgreSQL's cancel targets a backend, not a statement. A cancel that arrives after the query finished can hit the next statement on that session. Guardrails: unregister the statement before the connection returns to the pool (as above) so only in-flight statements are cancelled, and treat SQLSTATE 57014 on an unrelated statement as retryable for idempotent reads.
- **Cancel is not free.** For PostgreSQL the driver opens a new connection per cancel. At 5% of 10,000 requests per second that is up to 500 short connections per second to the replicas (fewer, since only losers still in flight are cancelled). If that is too much, lower the budget or use a pooler that forwards cancels.
- **The winner pays for the cancel.** `onComplete` runs on the winning subtask's thread, so the response waits for the cancel round trip (about a millisecond on a local network, bounded by the driver's cancel timeout). Only hedged requests pay it. If the bound is not acceptable, hand the cancel to a small dedicated executor and accept the interrupt race.
- **Interrupt beats cancel.** On a virtual thread, an interrupt during a socket read closes the socket. If that happens before the server processes the cancel, the connection is lost; the pool evicts and replaces it. The server-side timeout is the backstop. (Behaviour of interruptible socket I/O on virtual threads is per JEP 444; verify with your driver.)
- **Stale percentiles.** A delay computed from a five-minute window lags a sudden slowdown, so for a while far more than 5% of requests exceed it. The budget, not the delay, is what bounds the load; never run hedging without one.
- **Correlated slowness.** Both copies hit the same cold cache or the same lock. Hedge to a different replica, different availability zone if possible, and stop hedging a query class whose hedge win rate is low.
- **Metrics pollution.** Cancelled losers must not count as errors or feed the latency histogram that computes the hedge delay, or the delay drifts.

### Follow-ups

**1.** Send the second request when the first has been outstanding longer than a high percentile of the expected latency for that query class, typically p95 (5% extra load) or p99 (1%). Choose it from a rolling histogram maintained by the client, per query class and ideally per target, not from a constant: a constant is right on the day it is tuned and wrong after the next schema change. Bound it below (never hedge sooner than, say, a few milliseconds, so a cold histogram does not duplicate everything) and above (if p95 exceeds the request deadline minus the expected hedge latency, hedging cannot help and should be skipped). Then verify the outcome empirically: the observed hedge rate should sit at the intended fraction, and the hedge should win a meaningful share of the times it is sent.

**2.** Open a scope whose joiner completes on the first successful subtask: `StructuredTaskScope.open(Joiner.anySuccessfulResultOrThrow())` in JDK 25. `join()` returns the first successful result, the scope is cancelled, the other subtasks' threads are interrupted, and `close()` (the end of the try-with-resources block) does not return until they have terminated. If every subtask fails, `join()` throws `FailedException`. The delayed hedge is just a subtask that sleeps for the delay first; if the primary wins during the sleep, the sleep is interrupted and the hedge is never sent. The guarantee worth saying out loud is the closing-brace one: after the block, no copy of the request is still running on the client. What the scope cannot do is cancel the remote work, which is why the custom joiner above adds a server-side cancel.

**3.** It depends on the thread. A platform thread blocked in a classic `java.net.Socket` read is not interruptible: the interrupt flag is set and the read continues until data arrives or the socket timeout fires. A virtual thread blocked in the same read is woken and the socket is closed, so the driver throws and the connection is dead. In neither case is PostgreSQL told to stop: the backend is busy executing and only discovers the client is gone when it tries to send results or performs a liveness check. Real cancellation is `Statement.cancel()` from another thread (the driver sends an out-of-band cancel request and the original call fails with `query_canceled`), `Statement.setQueryTimeout` (the driver arms a timer that does the same), and a server-side `statement_timeout` as the last line of defence that works even if the client process dies.

**4.** Three mechanisms. A hedge budget: hedges are limited to a fraction of primary requests by a token bucket, so the worst case is a fixed, known multiplier (1.05×) no matter how slow the replicas become; when the bucket is empty, requests simply wait for their primary. Load-aware suppression: do not hedge when the client's own signals say the system is saturated (connection pool waiters, circuit breaker half-open, replica reporting overload or returning "busy"). No multiplication with retries: a hedged request counts as the retry; retries and hedges draw from the same budget, and only one layer of the stack hedges, otherwise three layers at 5% each compound and interact with retries. Real cancellation is part of this too, because it is what keeps the cost of a hedge at "a fraction of one query" instead of "one full extra query".

**5.** Anything that is not idempotent or not cheap. Writes and anything with side effects (payments, emails, counters, `SELECT ... FOR UPDATE`, sequence or id allocation) unless the operation carries an idempotency key that the server enforces. Expensive queries (reports, large scans, aggregations): the tail there is the query itself, and a duplicate doubles the heaviest work. Requests to a single shared resource with no second replica: a hedge to the same backend just queues behind itself. Operations with read-your-writes requirements where the second replica may be behind: the hedge can return older data than the primary would have. And anything during a declared overload or failover, when the right behaviour is to shed, not to duplicate.

### What a weak answer misses

- Assumes cancelling a future or interrupting a thread stops the query; never checks the database's view of the session.
- Uses a fixed hedge delay and no budget, so hedging adds the most load exactly when the replicas are slowest.
- Does not do the arithmetic that separates 1.05× from 2×, so cannot say what "expected" load is.
- Ignores correlated slowness and the hedge win rate, and so cannot tell whether hedging is helping.
- Forgets the idempotency restriction and the interaction between hedges and retries at other layers.

Related: J09 (timeouts that do not stop work, structured fan-out), J10 (API names across JDK versions), J13 (custom joiners and deadlines), J02 (explicit concurrency limits per dependency), J06 (no wait without a deadline).

---

## J13 — Partial results under a deadline

### The 60-second answer

Separate three things the current 200 lines have tangled together: the mechanism (start 12 calls, stop them all at a deadline, make sure none survives), the collection of what arrived, and the policy that decides whether what arrived is good enough. The mechanism is one `StructuredTaskScope` with a 250 ms timeout: when the block exits, every subtask thread has terminated, so "results arriving after the response was sent" cannot happen by construction rather than by careful locking. Collection is a small thread-safe joiner. The policy ("at least 9 of 12, pricing shard mandatory, otherwise fail; partial if fewer than 12") is a pure function over the collected replies, evaluated once, after the scope has closed, and unit-tested without any threads. The joiner also cancels early when the outcome is already decided, for example when the pricing shard has failed or a fourth shard has failed. The deadline is an absolute instant carried in request context; each shard call derives its own timeout from the time remaining and passes the remainder downstream.

### Mechanism from first principles

**Where the existing race comes from.** With latches and atomics, the response thread waits until a timer fires, then reads a shared collection while shard callbacks may still be appending to it. Any design in which the producers can outlive the consumer needs a "closed" flag checked atomically with every append, and that check-then-act pair is where the bug lives. The structural fix is to make producers unable to outlive the consumer: the consumer does not read until every producer thread has exited.

**Time budget.**

```
t=0 ms      request arrives, deadline = now + 300 ms (monotonic clock)
t=0..2      open scope, fork 12 subtasks (one virtual thread each)
t=2..250    shards answer; joiner records each reply as it completes
            early exit if: all 12 done | pricing shard failed | 4th failure (9 of 12 now impossible)
t=250       scope timeout: scope cancelled, unfinished subtask threads interrupted
t=250..~252 close() waits for those threads to unwind  (bounded only if the I/O is interruptible
            or has its own timeout <= remaining deadline)
t=~252      policy evaluated on a now-immutable set of replies
t=252..300  merge, rank, serialise, write response: ~48 ms reserve
```

The 50 ms gap between 250 and 300 is not slack; it pays for cancellation, merge and serialisation. If merge takes 60 ms at p99, the collection deadline has to be earlier.

**Policy arithmetic.** With 12 shards and a minimum of 9, three failures or stragglers are tolerable and the fourth decides the outcome. So the joiner can stop as soon as `failed > 12 − 9`, without waiting for the deadline: a request that cannot succeed should fail at 40 ms, not at 250 ms. Conversely it must not stop at 9 successes, because product wants "whatever arrived by 250 ms", so more is better until the deadline.

**What cancellation is.** Cancelling a scope interrupts the threads of unfinished subtasks and prevents new forks. It does not kill anything. A subtask blocked in an interruptible call (virtual-thread socket I/O, `HttpClient`, `Thread.sleep`, lock acquisition with `lockInterruptibly`) unwinds promptly. A subtask in non-interruptible code (a tight CPU loop, some native calls) keeps the scope's `close()` waiting. That is the honest cost of the guarantee: the response waits for the slowest non-cooperative subtask, so every shard call also needs its own timeout derived from the same deadline.

```
                         request thread (owner)
                                 |
              open(joiner, timeout=250ms)      <- captures scoped values (deadline, tenant)
        +--------+--------+------+------+--------+
        v        v        v             v        v
     shard-1  shard-2  shard-3  ...  shard-11  pricing      each: timeout = deadline.remaining()
        |        |        X(fail)       |        |
        +--------+-----> joiner.onComplete(reply)   (called on the subtask threads, concurrently)
                                 |
        join() returns, or TimeoutException at 250 ms -> close(): interrupt + wait for all threads
                                 |
                 CompletionPolicy.evaluate(replies)   (single thread, nothing else can write)
```

### Diagnosis

For the existing implementation, prove the race before replacing it, so the replacement can be shown to remove it.

1. **Find late writers.** Log, in the shard callback, whether the response has already been committed: `late_shard_reply_total{shard=...}`. Non-zero confirms replies are processed after the response. In traces, look for shard client spans whose end time is after the parent server span's end time.
2. **Find the lifetime leak.** During a slow-shard incident take a thread dump that includes virtual threads (`jcmd <pid> Thread.dump_to_file -format=json /tmp/threads.json`, see J06). With the old design the shard-call threads have no relation to a request; with a scope, the JSON groups them under the scope's thread container, with the owner thread identified, so "which request is this call for" is answerable.
3. **Measure the budget.** Histogram of time from deadline to response written. If p99 is above 50 ms, the 250/300 split is wrong or `close()` is waiting on a non-interruptible call. A per-shard histogram of "time from cancel to subtask exit" names the offender.
4. **Measure the policy outcomes.** `search_result_total{outcome=complete|partial|insufficient|pricing_missing}` and `shards_answered` as a histogram. A partial rate that jumps is an early warning of a shard problem that the endpoint is successfully hiding.

### Fix

**Immediate mitigation** for the current code: stop serving from a live collection. On deadline, atomically swap the shared result holder for a closed sentinel (`AtomicReference.getAndSet`) and build the response from the snapshot; callbacks that find the sentinel drop their result. That removes the user-visible race while the rewrite is done.

**Durable fix.** Replies are values, never exceptions, so the collector always knows which shard a failure belongs to:

```java
sealed interface ShardReply {
    int shard();
    record Ok(int shard, List<Hit> hits) implements ShardReply {}
    record Failed(int shard, Throwable cause) implements ShardReply {}
}

record Deadline(long atNanos) {                                   // absolute, on the monotonic clock
    static final ScopedValue<Deadline> CURRENT = ScopedValue.newInstance();
    static Deadline after(Duration d) { return new Deadline(System.nanoTime() + d.toNanos()); }
    Duration remaining() { return Duration.ofNanos(Math.max(0, atNanos - System.nanoTime())); }
    Deadline minus(Duration reserve) { return new Deadline(atNanos - reserve.toNanos()); }
}
```

The collector records replies and cancels early only when the outcome is already decided:

```java
final class ShardCollector implements StructuredTaskScope.Joiner<ShardReply, Void> {
    private final int total, minOk, pricingShard;
    private final Queue<ShardReply> replies = new ConcurrentLinkedQueue<>();
    private final AtomicInteger done = new AtomicInteger(), failed = new AtomicInteger();
    private volatile boolean pricingFailed;

    ShardCollector(int total, int minOk, int pricingShard) {
        this.total = total; this.minOk = minOk; this.pricingShard = pricingShard;
    }

    @Override
    public boolean onComplete(Subtask<? extends ShardReply> subtask) {   // concurrent, on subtask threads
        if (subtask.state() != Subtask.State.SUCCESS) {                  // bug or interrupt in the wrapper
            failed.incrementAndGet();
        } else {
            ShardReply r = subtask.get();
            replies.add(r);
            if (r instanceof ShardReply.Failed f) {
                failed.incrementAndGet();
                if (f.shard() == pricingShard) pricingFailed = true;
            }
        }
        return done.incrementAndGet() == total        // everything answered
            || pricingFailed                          // mandatory shard lost: cannot succeed
            || failed.get() > total - minOk;          // quorum no longer reachable
    }

    @Override public Void result() { return null; }
    List<ShardReply> replies() { return List.copyOf(replies); }
}
```

The policy is a pure function:

```java
final class CompletionPolicy {
    static SearchResponse evaluate(List<ShardReply> replies, int total, int minOk, int pricingShard) {
        List<ShardReply.Ok> ok = replies.stream()
            .filter(ShardReply.Ok.class::isInstance).map(ShardReply.Ok.class::cast).toList();
        if (ok.stream().noneMatch(r -> r.shard() == pricingShard))
            throw new SearchUnavailableException("pricing shard missing");
        if (ok.size() < minOk)
            throw new SearchUnavailableException("only " + ok.size() + " of " + total + " shards answered");
        return SearchResponse.merge(ok, /* partial = */ ok.size() < total);
    }
}
```

And the structure:

```java
SearchResponse search(Query q) throws InterruptedException {
    Deadline collectBy = Deadline.CURRENT.get().minus(Duration.ofMillis(50));     // 300 - 50 = 250 ms
    var collector = new ShardCollector(shards.size(), 9, PRICING_SHARD);

    try (var scope = StructuredTaskScope.open(collector, cf -> cf.withTimeout(collectBy.remaining()))) {
        for (Shard s : shards) {
            scope.<ShardReply>fork(() -> {
                try {
                    return new ShardReply.Ok(s.id(), s.query(q, collectBy.remaining()));   // per-call timeout
                } catch (InterruptedException e) {
                    throw e;                                                    // cancelled: not a reply
                } catch (Exception e) {
                    return new ShardReply.Failed(s.id(), e);
                }
            });
        }
        scope.join();
    } catch (StructuredTaskScope.TimeoutException deadlineReached) {
        // Expected. Fall through with whatever arrived.
    }
    // The scope is closed here: every subtask thread has terminated. Nothing can add to the collector.
    return CompletionPolicy.evaluate(collector.replies(), shards.size(), 9, PRICING_SHARD);
}
```

In JDK 25 a scope timeout makes `join()` throw `StructuredTaskScope.TimeoutException` rather than asking the joiner for a result, which is why the policy is evaluated after the block instead of in `Joiner.result()`. JDK 26 adds `Joiner.onTimeout()`, which allows the joiner itself to produce a result on timeout; either way, keeping the policy outside the joiner keeps it testable. The API is a preview feature in both releases.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Scope with timeout + collector + pure policy | No subtask outlives the response; policy is unit-testable; early exit | Preview API; `close()` waits for non-interruptible subtasks | Default on JDK 25+ where preview use is permitted (J10) |
| `allUntil(predicate)` built-in joiner | No custom class; cancel-on-predicate | Returns subtasks, so shard identity for failures must be recovered separately; less readable policy | Simple "stop after N failures" rules |
| `ExecutorCompletionService` + poll with remaining time, then `cancel(true)` on the rest | Works on any JDK | Must hand-write the "wait for cancelled tasks to exit" step, or accept orphans | Fallback when preview APIs are not allowed |
| `CompletableFuture.orTimeout` / `completeOnTimeout` per shard | Declarative | Timing out a future does not stop its task (J09); late completions still run | Only with clients that cancel the underlying I/O on future cancellation |
| Wait for all 12, no partials | Simplest, always complete | p99 equals the slowest shard's p99 | Internal or batch callers without a latency target |

### How the fix itself can fail

- **Non-interruptible shard calls.** `close()` blocks until they return, and the response is late. Guardrails: per-call timeout from the remaining deadline on every client; a metric on cancel-to-exit time; isolate clients that ignore interrupts behind their own timeouts (J09 follow-up 3).
- **Swallowed interrupts.** A shard client that catches `InterruptedException`, logs and retries converts cancellation into extra load. Code review rule: rethrow, or restore the flag and return (J34).
- **Partial becomes normal.** If one shard is always slow, every response is silently partial and ranking quality drops with no errors. Alert on the partial rate and on per-shard answer rate, and expose `partial: true` plus the missing shard list in the response so callers and caches can react. Do not cache partial responses with the normal time-to-live.
- **Early-exit policy bug.** A wrong cancel condition (for example stopping at 9 successes) quietly reduces recall. The policy and the cancel predicate are tested from the same table of cases.
- **Thundering fan-out.** 12 calls per request multiplied by retries is how aggregators take down shards. Shard clients need concurrency limits (J02), and retries inside the 250 ms window should be at most one hedged attempt drawn from a budget (J12).
- **Deadline skew.** Sending an absolute wall-clock deadline to another host makes correctness depend on clock sync. Send the remaining duration; each hop rebuilds its own absolute deadline on its own monotonic clock.

### Follow-ups

**1.** A joiner has three hooks: `onFork` (owner thread), `onComplete` (the completing subtask's thread, possibly concurrently, so it must be thread-safe) and `result` (owner thread, once, from `join`). Returning `true` from `onFork` or `onComplete` cancels the scope. For this policy the joiner does two jobs: record each reply, and cancel when the outcome is decided (all done, pricing failed, or more than three failures). It should not decide the final response under concurrency; that is done once on the owner thread from an immutable snapshot. On a JDK without the API, the equivalent is an `ExecutorCompletionService`: poll completions with the remaining time, apply the same early-exit predicate, then cancel the remainder and explicitly wait for them to finish before building the response. The explicit wait is the part hand-rolled versions leave out.

**2.** The deadline is an absolute instant on the local monotonic clock, bound once at the edge as a scoped value so that forked subtasks inherit it without parameters. Every blocking call derives its timeout from `remaining()`; nothing uses a fixed per-call timeout that could exceed what is left. Across the network, send the remaining budget minus a margin for the return trip (gRPC does this natively with its deadline header; for HTTP, a header carrying remaining milliseconds). The receiving service rebinds its own deadline and repeats the process for its own downstream calls and database statements (`setQueryTimeout`, `statement_timeout`). Two rules complete it: do not start a call if the remaining time is below the dependency's realistic minimum latency, and a server that receives an already-expired deadline rejects immediately instead of doing work nobody will read.

**3.** They are cancelled and reaped before the response is built. On timeout the scope is cancelled, their threads are interrupted, and the try-with-resources `close()` waits for them to terminate. Their results are discarded: a subtask that completes after cancellation is not reported to the joiner as a contribution to the result, and in any case the collector is only read after the scope has closed. On the wire, an interrupted virtual thread blocked in socket I/O has its socket closed; an HTTP/2 or gRPC client cancels the stream, which lets the shard stop working if it honours cancellation. If a shard does not, it finishes the query for nobody, which is wasted capacity but no longer a correctness problem. That waste is worth a metric (cancelled calls per shard) because it is the load that partial results hide.

**4.** Scopes nest like blocks. Suppose a shard subtask opens its own inner scope to query three replicas. If the inner scope's policy fails, the inner `join()` throws; the inner `close()` cancels and waits for the inner subtasks; the exception then leaves the outer subtask, which the outer joiner sees as one failed shard and counts against its quota. Failure travels up one level at a time and each level applies its own policy. Cancellation travels down: when the outer scope is cancelled, the outer subtask's thread is interrupted while blocked in the inner `join()`, which throws `InterruptedException`, and unwinding through the inner try-with-resources cancels and waits for the inner subtasks. The result is a tree in which no descendant outlives its ancestor. Scoped values, including the deadline, are inherited down the same tree.

**5.** Split the tests by what they can prove. Policy: table-driven unit tests of `CompletionPolicy.evaluate` with hand-built reply lists (12 ok, 9 ok, 8 ok, pricing missing, pricing failed), no threads and no clock. Early exit: drive the collector with fake shards that return or fail immediately and assert the scope ends long before the timeout. Deadline path: fake shards controlled by gates, not sleeps. "Fast" shards return at once; "stuck" shards block on a `CountDownLatch` that is never released, so they can only end by interruption. The test asserts that the response is partial with exactly the fast shards, that every stuck fake observed an interrupt, and that no fake is still running when `search` returns. The outcome does not depend on how long anything takes, only on the fact that stuck shards never finish, so a short real timeout is deterministic. For the deadline arithmetic, inject a fake time source into `Deadline`. Finally, run the suite repeatedly under CPU stress in CI to catch ordering assumptions.

### What a weak answer misses

- Fixes the race with more locking instead of removing the possibility that producers outlive the consumer.
- Puts the policy inside the concurrency code, where it cannot be tested without timing.
- Waits the full 250 ms even when the request already cannot succeed.
- Uses a fixed per-shard timeout unrelated to the request deadline, and forgets the time needed after collection.
- Says "cancel the rest" without asking whether the shard calls respond to interrupts and what `close()` waits for.

Related: J09 (why timeouts do not stop work), J10 (JDK 21 versus JDK 25 API), J11 (scoped context inheritance), J12 (first-success joiner, hedge budget), J06 (thread dumps with virtual threads), J34 (handling `InterruptedException`).

---

## J14 — Two-second G1 pauses on a 32 GB heap

### The 60-second answer

The three log lines are one causal chain. The service allocates 10–40 MB arrays; on a 32 GB heap G1 uses 16 MB regions, so anything of 8 MB or more is a humongous object, allocated directly into contiguous old-generation regions and never moved. Those allocations bypass the young generation, waste the tail of their last region, fragment the free-region space, and push old occupancy over the marking threshold, which is why cycles start with the cause `G1 Humongous Allocation`. With a 12 GB cache already sitting in old, free regions run short; a young collection then cannot find space to copy survivors into (`to-space exhausted`), which is slow on JDK 17 and leaves the heap almost full; the next allocation failure falls back to a stop-the-world full compaction of 32 GB (`Pause Full`). The 200 ms pause goal does not apply to any of these paths. Fix order: first change the allocation shape in code (stream or chunk the protobuf batches so nothing is humongous), then fix heap geometry (region size, reserve, and note that `-Xmx32g` has already lost compressed object pointers), then tune marking start from log evidence, and only then consider a different collector.

### Mechanism from first principles

**Region arithmetic.** G1 divides the heap into equal regions, aiming for about 2,048 of them, rounded to a power of two between 1 MB and 32 MB by ergonomics.

```
32 GB / 2048 = 16 MB regions          -> 2,048 regions
humongous threshold = region / 2      -> 8 MB
batch of 10 MB  -> 1 region  (16 MB)  -> 6 MB of the region unusable
batch of 20 MB  -> 2 regions (32 MB)  -> 12 MB unusable
batch of 40 MB  -> 3 regions (48 MB)  -> 8 MB unusable
```

Every decoded batch, and every buffer that held its bytes, is humongous. Across the 10–40 MB range the regions consumed are up to 1.6 times the bytes requested (worst just above a region boundary).

**What humongous allocation does differently.**

- It is allocated outside the young generation, in old-generation space, as a run of contiguous free regions. Contiguity is the expensive requirement: 300 free regions scattered singly cannot hold one 40 MB object.
- It is never copied. G1's main tool against fragmentation, evacuation, does not apply.
- Each humongous allocation checks old occupancy against the Initiating Heap Occupancy Percent (IHOP, default 45% with adaptive adjustment) and, if over, requests a concurrent marking cycle: the `Pause Young (Concurrent Start) (G1 Humongous Allocation)` line.
- It is reclaimed when marking finds it dead (at the Remark or Cleanup pause) or in a Full GC. There is one shortcut: humongous arrays of primitive types that nothing references can be reclaimed eagerly at any young pause. A `byte[]` qualifies only if it is unreferenced by then; a batch still being processed, or referenced from the cache, does not.

**The chain.**

```
  10-40 MB arrays                 12 GB cache in old
        |                                |
        v                                v
  humongous regions pile up  ->  old occupancy sits near IHOP (45% of 32 GB = 14.4 GB)
        |                                |
        |                     marking cycles run back to back, each needs seconds to finish
        v                                |
  free regions consumed outside young,   |
  free space fragmented into short runs  |
        |                                v
        +----------->  young GC starts with too few free regions for survivors/promotion
                                 |
                                 v
                       "to-space exhausted" (evacuation failure)
                       objects that could not be copied stay in place;
                       their regions become old; fix-up work is proportional
                       to the failed regions -> pause of 1-2 s
                                 |
                                 v
                       heap now nearly all old + humongous, young cannot be re-established
                                 |
                                 v
                       "Pause Full": stop-the-world mark-compact of 32 GB -> 1.5-2.5 s
```

G1 keeps a reserve of free regions for evacuation (`G1ReservePercent`, default 10%, here about 3.2 GB or 205 regions). Humongous allocations between collections eat into exactly that free space. The scenario does not give the batch rate; as an illustration, 10 batches per second averaging 25 MB is 250 MB/s of payload, around 350 MB/s of regions, so the entire reserve is gone in under 10 seconds unless marking and eager reclaim keep up.

**The 32 GB detail.** Compressed ordinary object pointers (compressed oops) require a heap below roughly 32 GB. `-Xmx32g` is at or over the limit, so the Java Virtual Machine (JVM) uses 8-byte references. A 12 GB cache of pointer-heavy objects would be noticeably smaller at `-Xmx31g`. A 32 GB heap can hold less than a 31 GB one.

### Diagnosis

1. **Read the pause causes, not just the durations.**

```bash
java -Xlog:gc*,gc+heap=debug,gc+humongous=debug,safepoint:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=100m ...
grep -cE "G1 Humongous Allocation" gc.log
grep -nE "To-space exhausted|Pause Full" gc.log
```

   Illustrative JDK 17 shape when the hypothesis is right (exact wording varies by update release):

```
GC(4211) Pause Young (Concurrent Start) (G1 Humongous Allocation) 21480M->20912M(32768M) 38.412ms
GC(4217) To-space exhausted
GC(4217) Pause Young (Normal) (G1 Evacuation Pause) 31744M->31520M(32768M) 1843.117ms
GC(4218) Pause Full (G1 Compaction Pause) 31520M->19104M(32768M) 2412.530ms
```

   Three things to read: the share of concurrent cycles started by humongous allocation (should be near zero in a healthy service); heap occupancy just before the failed evacuation (31.7 of 32.8 GB: there was no room); and occupancy after the Full GC (about 19 GB: that is the true live set plus cache, so 13 GB of what filled the heap was garbage that G1 could not reclaim in time).

2. **Quantify humongous regions.** With `gc+heap=debug` each collection prints region counts by type; look for the `Humongous regions: N->M` line. Hundreds of humongous regions, and a number that only falls after Remark or Full GC, confirms that they are not being eagerly reclaimed.

3. **Find the allocation sites.** Humongous objects are allocated outside thread-local allocation buffers, so Java Flight Recorder (JFR) records them with stacks:

```bash
jcmd <pid> JFR.start name=alloc settings=profile duration=120s filename=/tmp/alloc.jfr
jfr print --events jdk.ObjectAllocationOutsideTLAB /tmp/alloc.jfr | grep -A14 "allocationSize = [0-9.]* MB"
```

   Expect stacks through `InputStream.readAllBytes`, `ByteArrayOutputStream.grow` (which also doubles and copies, so one 40 MB batch creates 8, 16, 32 and 64 MB arrays on the way), `ByteString.copyFrom` and `parseFrom(byte[])`.

4. **Check marking keeps up.** Time from `Concurrent Mark Cycle` start to the first `Pause Young (Mixed)`; if the heap fills during that interval, marking starts too late or takes too long (`ConcGCThreads`).

5. **Check pointer compression and region size.** `jcmd <pid> VM.flags | tr ' ' '\n' | grep -E "UseCompressedOops|G1HeapRegionSize|MaxHeapSize"`.

### Fix

**Immediate mitigation (flags, restart only).**

```bash
-Xms31g -Xmx31g                       # regain compressed oops; or go well above 32g, never "just at" it
-XX:G1HeapRegionSize=32m              # humongous threshold becomes 16 MB; batches under 16 MB are ordinary
-XX:G1ReservePercent=20               # more free regions kept for evacuation
-XX:+ParallelRefProcEnabled
-Xlog:gc*,safepoint:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=100m
```

On JDK 17 the largest region size that can be set is 32 MB, so 16–40 MB batches remain humongous. Later JDKs accept larger region sizes with an explicit flag (I recall up to 512 MB from JDK 18; verify for your version), at the cost of coarser collection sets. This is mitigation, not a fix.

**Durable fix 1: change the allocation shape.** Do not materialise a batch as one array.

```java
// Before: one 10-40 MB byte[] plus one large parsed object graph per batch.
// FeedBatch batch = FeedBatch.parseFrom(in.readAllBytes());

// After: the producer writes length-delimited items; the consumer parses one at a time.
try (InputStream in = new BufferedInputStream(body, 64 * 1024)) {
    FeedItem item;
    while ((item = FeedItem.parseDelimitedFrom(in)) != null) {   // null at clean end of stream
        ranker.accept(item);                                      // each item: KBs, dies young
    }
}
```

If the wire format cannot change, cap the producer's batch size so that the largest contiguous array is below the humongous threshold (under 8 MB at 16 MB regions), or read into a pooled direct buffer and parse with `CodedInputStream.newInstance(ByteBuffer)` so the big contiguous block is off-heap and reused. Also audit growable collections: an `ArrayList` of two million references has a 16 MB backing array without compressed oops.

**Durable fix 2: stop the cache from crowding the collector.** 12 GB of long-lived objects in a 32 GB heap means IHOP is reached with little transient load. Options, in order of preference: make the cache denser (primitive arrays or serialised values instead of object graphs), move it off-heap, or size the heap so that live set plus cache is under roughly half of it.

**Durable fix 3: tune from evidence.** If marking still starts too late after the allocation fix, lower the threshold explicitly: `-XX:-G1UseAdaptiveIHOP -XX:InitiatingHeapOccupancyPercent=35`, and give marking more threads (`-XX:ConcGCThreads`). Change one thing per experiment and compare a full day of logs.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Stream or chunk the batches | Removes humongous allocation entirely; garbage dies young | Code and possibly wire-format change | Always first; it is the cause |
| `G1HeapRegionSize=32m` | Threshold 16 MB with one flag | Fewer, larger regions (about 1,000): coarser collection sets, more waste per partly filled region; does not cover 16–40 MB | Immediate mitigation |
| Higher `G1ReservePercent` | Fewer evacuation failures | Less usable heap for young; more frequent collections | When logs show to-space exhaustion with fragmented free space |
| Lower IHOP / more concurrent threads | Marking finishes before the heap fills | More concurrent CPU, more marking cycles | When logs show the heap filling during marking |
| `-Xmx31g` | Compressed oops: smaller live set, better cache locality | 1 GB less nominal heap | Any heap configured between about 30 and 40 GB |
| Bigger heap (48–64 GB) | Headroom for everything | Memory cost; longer Full GC if one still occurs | When the live set is legitimately large |
| Off-heap cache | Removes 12 GB from GC's view | Serialisation cost on access, manual memory accounting | Cache dominates the live set |
| Generational ZGC (needs JDK 21+) | Sub-millisecond pauses, no evacuation failure | More headroom and CPU; allocation stalls if under-provisioned (J15) | After the code fix, if the latency target needs it |

### How the fix itself can fail

- **Region size hides the problem until payloads grow.** With 32 MB regions a future 20 MB batch is humongous again. Guardrail: alert on any `G1 Humongous Allocation` cause and on humongous region count; enforce a maximum batch size at the producer.
- **Bigger reserve shrinks young.** More frequent young collections raise promotion of short-lived objects, which raises old occupancy. Check promotion rate after the change.
- **Streaming changes failure semantics.** A batch that fails halfway has already delivered half its items to the ranker. Make the consumer idempotent per item, or stage items until the stream ends.
- **Off-heap cache moves the problem.** Direct memory is outside the heap limit and inside the container limit (J16), and a leak there is harder to see.
- **Manual IHOP is static.** A hand-set threshold that is right today is wrong after the cache grows. Re-evaluate, or return to adaptive mode once the humongous pressure has gone.
- **Full GC remains possible.** Keep an alert on any `Pause Full`; in a healthy G1 service the count is zero.

### Follow-ups

**1.** An object is humongous when its size is at least half a region; here that is 8 MB. The costs: it is allocated directly in the old generation as contiguous regions, so it skips the cheap "die young" path; the unused tail of its last region is wasted until the object dies; it needs contiguous free regions, so a fragmented heap can fail a humongous allocation while gigabytes are free; it is never moved, so it pins fragmentation in place; every such allocation can trigger a concurrent cycle; and it is normally only reclaimed after a completed marking cycle, with the eager-reclaim exception for unreferenced primitive arrays at young pauses. In short, G1's generational and incremental machinery is bypassed, and frequent humongous allocation turns G1 into a collector that depends on concurrent marking keeping up with the allocation rate.

**2.** A young or mixed collection copies live objects out of the collection-set regions into free regions (survivor or old "to-space"). If it runs out of free regions part-way, the remaining live objects cannot be moved. G1 marks them as forwarded to themselves, keeps their regions as old regions, and after the pause has to repair those regions. On JDK 17 this is a slow path and the pause grows with the amount that failed; later releases made it considerably cheaper, which is one argument for upgrading. The collection reclaimed little, the young generation's regions have become old regions, and free space is now close to zero. The next allocation cannot be satisfied, young cannot be resized into space that does not exist, and G1's last resort is a full stop-the-world mark-compact of the whole heap. So the Full GC is not a separate problem; it is the consequence of an evacuation failure in a heap whose free space was consumed by humongous objects.

**3.** Flags first, because they can ship today: `-Xmx31g` (or a deliberate move well past 32 GB), `-XX:G1HeapRegionSize=32m`, `-XX:G1ReservePercent=15` to 20, and full GC logging. Then, guided by logs, IHOP and `ConcGCThreads`. I would not touch `MaxGCPauseMillis`, young-generation sizing flags (`-Xmn`, `NewRatio`), which disable G1's pause control, or tenuring thresholds; none addresses the cause. In code: stream or chunk the batches so no array reaches half a region; stop building large intermediate copies (`readAllBytes`, `ByteArrayOutputStream`, `toByteArray`); pre-size or segment large collections; and make the cache compact or off-heap. The code change removes the cause; the flags widen the margin.

**4.** A goal. G1 uses it as input to a prediction model: it sizes the young generation and chooses how many old regions to add to each mixed collection so that the predicted pause fits. To chase a smaller goal it shrinks young (more frequent collections, more premature promotion, lower throughput) and takes fewer old regions per mixed collection (slower reclamation of old space, so a higher risk of falling behind and ending in a Full GC). It has no control over the things hurting this service: evacuation failure handling, Full GC, and time to reach the safepoint (J17) are outside the model. Setting the goal lower here would make things worse by reducing reclamation per pause.

**5.** It would remove the pauses, not the pressure. ZGC relocates concurrently, places large objects on their own pages and does not have an evacuation-failure-to-Full-GC path that stops the world for seconds. But on JDK 17 ZGC is single-generation: every cycle marks the whole live set including the 12 GB cache, and if the application allocates faster than a cycle can free memory, threads block in allocation stalls (J15), which are pauses under another name. It never uses compressed oops (already lost here), and it needs more free headroom than G1, so I would budget a larger heap (on the order of 1.5 times) and 10–20% more CPU, to be measured. The sensible path is to fix the allocation shape first, then, if the service needs single-digit-millisecond pauses, move to JDK 21 or later and generational ZGC, validated under peak allocation rate with stall logging as the gate.

### What a weak answer misses

- Lists flags without reconstructing the chain, so cannot say which flag addresses which link.
- Does not compute the region size and threshold, and so misses that every batch is humongous and that 32 MB regions still leave half of them humongous.
- Misses that `-Xmx32g` disables compressed oops.
- Treats `MaxGCPauseMillis` as a guarantee and lowers it.
- Proposes ZGC as a switch without a headroom and CPU budget, and on a JDK where it is not generational.

Related: J15 (headroom and allocation stalls with ZGC), J16 (off-heap memory inside the container limit), J17 (pauses that are not GC), J19 (choosing a collector per workload), J20 (GC threads under a CPU quota), J21 (compressed oops thresholds and footprint).

---

## J15 — Allocation stalls after moving to ZGC

### The 60-second answer

ZGC removes long stop-the-world pauses by doing marking and relocation concurrently with the application. Concurrent means the application keeps allocating while the collector works, so the collector must finish freeing memory before the free space runs out. When it loses that race, a thread that asks for memory and finds none is blocked until the collector frees some: that is an allocation stall, and to the request it is indistinguishable from a pause. The numbers here make the race tight: 16 GB heap, 9 GB live, so at most 7 GB free, and 2.5 GB/s of allocation consumes that in 2.8 seconds. Any collection cycle that takes longer than that under peak load, with the default two or so concurrent GC threads competing with a busy application on 8 vCPUs, stalls. The 20% CPU increase is the price of concurrent work plus barriers. Options, in the order I would evaluate them: cut the allocation rate, give the collector more headroom (larger heap) and more CPU (more cores, more concurrent threads), move to a newer JDK whose generational ZGC is more mature, or conclude that G1's 120 ms worst case with better p99.9 is the right trade for this service.

### Mechanism from first principles

**The race, with the scenario's numbers.**

```
heap max            16.0 GB
live set             9.0 GB     (survives every old collection)
free at best         7.0 GB     (immediately after a perfect collection)
allocation rate      2.5 GB/s   at peak
time to exhaustion   7.0 / 2.5 = 2.8 s   (if nothing is reclaimed in that window)
```

For no stall to occur, memory must be handed back to the allocator faster than 2.5 GB/s on average, with no gap longer than the free space can cover. A collection cycle only frees memory near its end (after marking, when empty pages are released and relocation frees more), so the requirement is roughly:

```
free_at_cycle_start  >=  allocation_rate x cycle_duration  +  relocation headroom
```

If a young collection takes 1 s under load, it needs 2.5 GB free at the start plus space to relocate survivors into. If it takes 3 s because the GC threads are being starved, it needs 7.5 GB, which does not exist.

**Why generations help and why they are not enough here.** Generational ZGC collects the young generation frequently and cheaply (most objects die young, so there is little to mark and relocate) and the old generation rarely. A young collection does not need to mark the 9 GB of old objects. But three effects still bite: objects that survive long enough are promoted and old grows until a major collection marks the entire 9 GB, which takes seconds on two threads; young and old collections share the same concurrent threads and the same CPUs as the application; and the usable young space is not 7 GB, because floating garbage, survivors and relocation reserve occupy part of it.

**Why CPU went up 20%.** Three sources. Concurrent GC threads run alongside the application instead of inside short pauses. Barriers: every reference load executes a load barrier, and generational mode adds store barriers to maintain old-to-young remembered sets. And ZGC does not support compressed object pointers, so references are 8 bytes where G1 at 16 GB used 4: the same data occupies more memory (the 9 GB live set may well have been nearer 7 GB under G1), which means more cache misses and more bytes allocated per second for the same work. The migration itself reduced the headroom.

**Why CPU saturation turns into stalls.** With 8 vCPUs and the application busy at peak, concurrent GC threads compete for time. If the container is also quota-limited (J20), GC threads and application threads draw from the same quota. A cycle that takes 0.8 s on an idle machine takes 2–3 s when it gets a fraction of a core, and the required headroom scales with it.

```
free
7 GB |\            young cycle too slow                 |\
     | \                                                | \
     |  \        GC starts          GC frees pages      |  \
     |   \          v                    v              |   \
     |    \_________.....................^             ...
0 GB |              |<-- STALL: allocating threads --->|
     +--------------------------------------------------------> time
           2.8 s
```

### Diagnosis

1. **Confirm and size the stalls.**

```bash
-Xlog:gc*,gc+stats=info,safepoint:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=100m
grep "Allocation Stall" gc.log | awk '{print $NF}' | sort -n | tail
```

   Illustrative lines (thread name and duration per stalled thread):

```
[info][gc] Allocation Stall (bid-handler-412) 212.332ms
[info][gc] Allocation Stall (bid-handler-87) 41.905ms
```

   Collections whose cause is `Allocation Stall` rather than `Allocation Rate` or `Proactive` mean the collector was started by exhaustion, not by its own prediction. JFR records the same thing as `jdk.ZAllocationStall` events with the stalled thread and duration.

2. **Measure cycle time against time-to-exhaustion.** For each young and old collection, take the duration from the log and the heap usage at start. Right hypothesis: at peak, cycle durations approach or exceed (free at start ÷ allocation rate). The periodic statistics table (`gc+stats`) reports allocation rate averages and maxima; check the 10-second maximum, not the average, because spikes cause the stalls.

3. **Check who has the CPU.** GC threads are visible by name: `top -H -p <pid>` or `ps -L -o tid,comm,pcpu -p <pid>` and look at the ZGC worker threads. If they are runnable but getting little time while the process is at its CPU ceiling, the collector is starved. Check container throttling (`cpu.stat`: `nr_throttled`, `throttled_usec`).

4. **Find the allocators.**

```bash
jcmd <pid> JFR.start name=alloc settings=profile duration=120s filename=/tmp/alloc.jfr
jfr print --events jdk.ObjectAllocationSample /tmp/alloc.jfr > alloc.txt
# or: asprof -e alloc -d 60 -f alloc.html <pid>
```

   2.5 GB/s on 8 vCPUs is about 310 MB/s per core, which is high. Usual suspects in a bidding path: per-request buffers, JSON or protobuf object trees, boxing in maps, string concatenation in logging, defensive copies.

5. **Confirm the configuration.** `-Xlog:gc+init` prints the mode, heap sizes and thread counts at startup. On JDK 21, check that `-XX:+ZGenerational` is actually set; without it the service is running the single-generation collector, which must mark all 9 GB on every cycle and is far more exposed.

### Fix

**Immediate mitigation: headroom and threads.**

```bash
# JDK 21: generational mode is opt-in
-XX:+UseZGC -XX:+ZGenerational
-Xms24g -Xmx24g                 # 15 GB free instead of 7 GB: 6 s of allocation at peak instead of 2.8 s
-XX:SoftMaxHeapSize=20g         # aim to stay under 20 GB; the last 4 GB is stall insurance
-XX:ConcGCThreads=3             # from the ergonomic default; only with CPU to spare
-XX:+AlwaysPreTouch             # no page-commit latency at peak
-Xlog:gc*,gc+stats=info:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=100m
```

Raise the pod's memory limit to match (heap is not the only consumer, see J16) and, if the pod is CPU-limited, raise the limit or request so that three GC threads plus the application fit.

**Durable fix: allocate less.** Halving the allocation rate doubles the time to exhaustion and halves GC CPU, which no flag can do. Typical changes: parse into reusable or flyweight structures instead of object trees; reuse encoders and buffers through a bounded pool (not thread-locals if the service uses virtual threads, see J03); replace boxed maps with primitive collections; remove per-request copies. Set an allocation budget per request (bytes per bid) and track it as a metric, so regressions are caught in CI and canaries.

**Durable fix: size memory and CPU together.** A planning rule I use (a rule of thumb, not a specification): headroom of at least peak allocation rate × worst-case cycle time under load × 2. With a 2 s cycle that is 2.5 × 2 × 2 = 10 GB, so heap ≈ 9 + 10 = 19–20 GB; the 16 GB heap gives 7. And CPU: reserve the concurrent GC threads as real cores in the capacity model rather than assuming they are free.

Sensitivity, using time-to-exhaustion = (heap − live set) ÷ allocation rate. The cycle under load has to fit inside this number with margin:

| Heap | Live set | Free | At 2.5 GB/s | At 1.75 GB/s | At 1.25 GB/s |
|---|---|---|---|---|---|
| 16 GB | 9 GB | 7 GB | 2.8 s | 4.0 s | 5.6 s |
| 20 GB | 9 GB | 11 GB | 4.4 s | 6.3 s | 8.8 s |
| 24 GB | 9 GB | 15 GB | 6.0 s | 8.6 s | 12.0 s |
| 16 GB | 7 GB (cache trimmed) | 9 GB | 3.6 s | 5.1 s | 7.2 s |

The table makes the trade explicit: 8 GB more heap buys about as much as halving the allocation rate, and the two multiply. Scaling out has the same effect as the allocation columns, because each JVM then sees a fraction of the traffic.

**Make it observable.** Export stall count and total stalled time from JFR (`jdk.ZAllocationStall`) or from the log line, and alert on any stall at all: in a correctly sized service the expected number is zero, so the alert has no noise.

**Upgrade.** JDK 21 was the first release of generational ZGC. It became the default ZGC mode in JDK 23 and the only mode in JDK 24, with heuristic improvements along the way. Moving to JDK 25 is a low-risk part of the fix.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Reduce allocation rate | More time to exhaustion, less GC CPU, helps every collector | Engineering time; risk of pooling bugs | Always; start with the top three allocation sites |
| Larger heap (24 GB) | Directly extends the race window | 50% more memory per pod | Stalls are occasional and memory is cheaper than latency |
| More `ConcGCThreads` | Shorter cycles | CPU taken from the application; useless if CPU is already saturated | Spare cores exist |
| More vCPUs | Shorter cycles and more application capacity | Cost | CPU is the binding constraint |
| `SoftMaxHeapSize` below `-Xmx` | Collector starts earlier, keeps a reserve | More frequent cycles, more GC CPU | Paired with a larger `-Xmx` |
| Upgrade to JDK 23+ | Maturer generational heuristics, generational by default | Upgrade effort | Whenever possible |
| Return to G1 | Lower CPU, compressed oops, no stalls | 100+ ms worst-case pauses | Throughput or cost matters more than max pause, or p99.9 is better on G1 |
| Scale out (more pods, same size) | Lower allocation rate per JVM | More instances | Stateless service; often the cheapest fix |

### How the fix itself can fail

- **Heap raised without raising the container limit.** The pod is OOM-killed instead of stalling (J16). Heap, non-heap and limit are changed together.
- **More GC threads on a throttled pod.** They burn the quota faster and stall everything (J20). Check `nr_throttled` before and after.
- **`SoftMaxHeapSize` set too low.** The collector runs continuously trying to stay under a target that the live set does not fit, and CPU climbs. Keep it comfortably above live set plus normal young usage.
- **Object pooling done badly.** Pools create long-lived objects that are mutated constantly: more store-barrier work, cross-request data bugs, and a larger old generation. Pool only large, expensive-to-create buffers; let small objects die young.
- **Averages hide spikes.** A fix validated at average load still stalls in the first seconds of a traffic burst. Test with the production burst profile, and gate on "zero allocation stalls" at peak plus a margin.
- **No alert.** Stalls were found by p99.9 regression. Add an alert on stall count and duration from JFR or log-derived metrics so the next regression is seen as a GC signal.

### Follow-ups

**1.** An application thread needs a new allocation page (its thread-local buffer is exhausted or the object is large). The page allocator has no free page and cannot grow the heap past `-Xmx`. Instead of throwing, the thread queues an allocation request, a collection is requested with cause "allocation stall" if one is not already running, and the thread blocks. As the collector releases pages, queued requests are satisfied in order and threads resume. It is not a safepoint: threads that do not allocate keep running. But at 2.5 GB/s almost every request thread allocates within milliseconds, so in practice the whole service stops. If a full collection still cannot free memory, the result is `OutOfMemoryError`. The stall is back-pressure from the collector to the mutators, applied at the worst possible time.

**2.** Enough that the application cannot exhaust free memory during one collection cycle at peak allocation rate, plus space for relocation and floating garbage (objects that died after being marked live). Here: free memory is 16 − 9 = 7 GB; at 2.5 GB/s that is 2.8 s. To be safe the worst-case cycle must be well under that, and measured cycles under load are the input. Using the planning rule above with a 2 s loaded cycle: 2.5 GB/s × 2 s × 2 = 10 GB of headroom, a 19–20 GB heap, and I would round to 24 GB to absorb bursts. Equivalently, with the heap fixed at 16 GB, the allocation rate would have to drop to about 7 GB ÷ (2 s × 2) = 1.75 GB/s. The same formula says what a 30% traffic increase costs, which is how I would present it to capacity planning.

**3.** `-XX:SoftMaxHeapSize` is a target, not a limit: the collector's heuristics try to keep heap usage under it and start cycles accordingly, but the heap may grow up to `-Xmx` rather than stall. It has two uses. Footprint: let the heap stay small normally and use the rest only in bursts (it can be changed at runtime with `jcmd <pid> VM.set_flag SoftMaxHeapSize <bytes>`). Reserve: with `-Xmx24g` and a soft limit of 20 GB, the collector behaves as if it had 20 GB and the last 4 GB absorbs mispredictions. `-XX:ConcGCThreads` is the maximum number of threads doing concurrent work. More threads shorten cycles and reduce required headroom, and take CPU from the application; too few and the collector cannot keep up. The default is a fraction of the available processors (check `-Xlog:gc+init` for the value on your build), and ZGC adjusts the number in use dynamically up to that maximum. Raising it only helps if those threads can actually get CPU.

**4.** On JDK 21 and 22, `-XX:+UseZGC` alone selects the original single-generation collector; generational mode needs `-XX:+ZGenerational`. In JDK 23, generational is the default mode when ZGC is selected, and the single-generation mode is deprecated. In JDK 24 the single-generation mode is removed and the `ZGenerational` flag no longer has any effect beyond a warning. Operationally: remove the flag from templates when moving to 24 or later to avoid startup warnings; re-baseline after upgrading from non-generational, because the generational collector has different CPU and footprint characteristics (store barriers and remembered sets, but far less marking work); and note that monitoring changes, with separate minor and major cycles and pauses reported by the management beans.

**5.** When its pauses are within the service-level objective and the extra cost of a concurrent collector buys nothing users can see. Concretely: the latency target is tens of milliseconds or looser (G1 at 120 ms worst case with a better p99.9 arguably already wins for this service unless the objective is on max pause); the heap is under about 32 GB so G1 keeps compressed oops and a smaller footprint; CPU is the constrained resource or the pods are small (ZGC's concurrent threads and barriers need spare cores); memory is expensive and the live set is more than about half the heap; or the allocation rate is very high relative to free space and cannot be reduced. G1 degrades more gracefully under memory pressure: pauses get longer in steps, where ZGC goes from sub-millisecond to hundreds of milliseconds of stall. The decision is by measurement on production traffic, with p99.9, CPU per request and memory per pod side by side.

### What a weak answer misses

- Says "ZGC is pauseless" and cannot explain a stall as lost race between allocation and concurrent reclamation.
- Does no arithmetic: 7 GB free at 2.5 GB/s is 2.8 s, and that single number explains the incident.
- Adds GC threads without checking whether CPU is available, or raises the heap without raising the container limit.
- Ignores that losing compressed oops inflated the live set and the allocation rate when moving from G1.
- Never questions whether sub-millisecond pauses were needed for this service.

Related: J14 (G1 failure chain and when ZGC is considered), J16 (container memory budget when the heap grows), J19 (collector selection and throughput cost), J20 (GC threads under CPU quota), J03 (pooling versus thread-local caches), J21 (compressed oops and object size).

---

## J16 — OOMKilled with the heap at 60%

### The 60-second answer

Exit code 137 with no `OutOfMemoryError` means the Linux kernel killed the process because the container's control group (cgroup) exceeded its memory limit. The kernel counts resident memory of the whole process, and the Java heap is only one part of it. With a 4 GiB limit and `MaxRAMPercentage=75`, the heap may commit up to 3 GiB, leaving 1 GiB for everything else: metaspace, the code cache, 400 thread stacks, GC data structures, direct buffers used by Netty and gRPC, and memory allocated with `malloc` by the native compression library and by the C library itself. A healthy service of this shape needs 600–900 MiB outside the heap, so the budget was already thin, and something in the non-heap part is growing over days. The method: build a resident-memory budget line by line, use Native Memory Tracking (NMT) to account for what the JVM allocated, compare its total with the process's resident set size (RSS), and investigate the gap with `pmap` and a profiling allocator, because the gap is where JNI libraries and allocator fragmentation live. Then fix the growing consumer and set the heap from "limit minus measured non-heap", not from a percentage.

### Mechanism from first principles

**Two different limits, two different enforcers.** The JVM enforces `-Xmx`, `MaxMetaspaceSize`, `MaxDirectMemorySize` and throws `OutOfMemoryError` when one is hit. The kernel enforces the cgroup limit on the sum of the process's resident anonymous memory, some kernel memory (socket buffers, page tables) and page cache attributable to the container, and it responds with `SIGKILL`. The JVM cannot catch that signal: no error, no heap dump, no shutdown hook.

**Used versus committed versus resident.** "Heap usage never exceeds 1.9 GB" is the wrong measure. The kernel charges for pages the process has touched and not returned. G1 may have committed 2.5–3 GB of heap during a burst; those pages stay resident after the objects die unless the collector uncommits them. What counts toward the limit is heap committed and touched, not heap used.

**The budget.**

```
Container limit                                              4096 MiB
---------------------------------------------------------------------
Java heap (max 75% = 3072; resident = committed and touched)  1900-3072
Metaspace + compressed class space                             120-250
Code cache (JIT-compiled code; 240 MiB reserved by default)     60-150
Thread stacks: 400 x 1 MiB reserved; resident ~100-250 KiB each 40-100   (worst case 400)
GC structures (card table, remembered sets, mark bitmaps)      100-250
Direct buffers (Netty/gRPC pooled arenas)                      100-500   (default cap = max heap = 3072!)
Symbols, interned strings, compiler arenas, JVM internals       50-120
NMT's own bookkeeping, if enabled                               10-30
---------------------------------------------------------------------
Visible to NMT, non-heap                                       ~500-1400
---------------------------------------------------------------------
Native library malloc (compression contexts, TLS, epoll)       unknown   <- not visible to NMT
glibc malloc arenas: fragmentation, retained free memory       unknown   <- not visible to NMT
Kernel: socket buffers, page tables                             20-100
```

Even the low end (2,400 heap committed + 500 non-heap) leaves about 1.1 GiB of slack, and a native consumer growing at 150–300 MiB per day uses that up in a few days. The pattern "killed every few days" is a slow leak or slow fragmentation, not a sizing error alone; but the sizing error (a 75% heap in a process with Netty, 400 threads and JNI) is what makes it fatal so quickly.

**Why direct memory is a trap here.** If `-XX:MaxDirectMemorySize` is not set, the limit for direct `ByteBuffer`s defaults to the maximum heap size, 3 GiB in this pod. Netty keeps its own counter with a similar default. So the configuration permits 3 GiB of heap plus 3 GiB of direct memory inside a 4 GiB container: the JVM-level limits can never fire before the kernel does.

**Why the native library and glibc matter.** Memory obtained by C code through `malloc` is invisible to the JVM. Two classic growth patterns: native resources that are freed only when a Java wrapper is closed (compression streams and contexts, `Deflater`/`Inflater`), which leak if `close()`/`end()` is missed and garbage collection of the tiny Java wrapper is infrequent; and allocator fragmentation, where freed memory is kept in per-thread arenas and not returned to the kernel.

### Diagnosis

1. **Confirm who killed it.**

```bash
kubectl describe pod <pod> | grep -A6 "Last State"
#   Last State:  Terminated
#     Reason:    OOMKilled
#     Exit Code: 137
kubectl exec <pod> -- cat /sys/fs/cgroup/memory.events      # cgroup v2: oom_kill counter
kubectl exec <pod> -- cat /sys/fs/cgroup/memory.stat | grep -E "^(anon|file|kernel_stack|sock|slab) "
```

   `anon` near the limit means process memory; a large `file` component means page cache (usually reclaimable, rarely the cause).

2. **Turn on NMT and take a baseline.** It must be enabled at startup; summary mode costs a few percent.

```bash
JAVA_TOOL_OPTIONS="-XX:NativeMemoryTracking=summary"
jcmd 1 VM.native_memory baseline
# ... 12-24 hours later ...
jcmd 1 VM.native_memory summary.diff scale=MB
```

   Read the `committed` numbers and their deltas per category (Java Heap, Class, Thread, Code, GC, Compiler, Internal, Other, Symbol, and so on). Direct buffers and other `Unsafe` allocations appear under `Other` on current JDKs. A category growing by hundreds of MiB names the culprit inside the JVM: `Thread` (thread leak), `Class` (class-loader leak, J36), `Other` (direct buffers, J38).

3. **Compute the gap.**

```bash
grep -E "VmRSS|RssAnon|RssFile" /proc/1/status
cat /proc/1/smaps_rollup
# gap = RssAnon - (NMT total committed)
```

   If NMT is flat while RSS climbs, the growth is outside the JVM's accounting: native library allocations or allocator retention. Note that NMT "committed" can also exceed RSS, because committed-but-untouched pages are not resident; compare trends, not single values.

4. **Look at the mappings.**

```bash
pmap -x 1 | sort -k3 -n -r | head -40
```

   glibc arenas show up as many anonymous mappings of up to 64 MiB (65,536 KiB reserved, often as a resident part plus an inaccessible remainder). Dozens of them with tens of MiB resident each is the arena signature.

5. **Attribute native allocations.** Run one canary pod with a profiling allocator:

```bash
LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
MALLOC_CONF=prof:true,lg_prof_interval:30,prof_prefix:/tmp/jeprof
jeprof --show_bytes --text $(which java) /tmp/jeprof.*.heap | head -30
```

   The top entries give native call stacks: for a compression leak they end in the library's context or stream creation functions called from its JNI entry points. Recent async-profiler releases also have a native-memory profiling mode (check your version). If RSS simply stops growing under jemalloc, the diagnosis is glibc fragmentation rather than a leak.

6. **Cross-check direct memory.** JMX `java.nio:type=BufferPool,name=direct` (`MemoryUsed`, `Count`) and Netty's `PooledByteBufAllocator` metrics (used direct memory, number of arenas). Netty by default allocates direct memory in a way the JDK's `BufferPool` bean does not count, so use both.

### Fix

**Immediate mitigation.** Cap what can be capped and widen the gap between heap and limit.

```yaml
resources:
  requests: { memory: "4Gi", cpu: "2" }
  limits:   { memory: "4Gi" }
env:
  - name: JAVA_TOOL_OPTIONS
    value: >-
      -Xms2400m -Xmx2400m
      -XX:MaxDirectMemorySize=512m
      -Dio.netty.maxDirectMemory=536870912
      -XX:MaxMetaspaceSize=256m
      -XX:ReservedCodeCacheSize=160m
      -Xss512k
      -XX:NativeMemoryTracking=summary
      -XX:+ExitOnOutOfMemoryError
  - name: MALLOC_ARENA_MAX
    value: "2"
```

Budget check: 2,400 heap + 512 direct + 256 metaspace + 160 code cache + 200 thread stacks (400 × 512 KiB, worst case) + 200 GC + 100 other = 3,828 MiB worst case, leaving about 270 MiB for native libraries and the kernel. That is tight but every JVM-managed area now fails with a diagnosable `OutOfMemoryError` before the kernel acts.

**Durable fix: the growing consumer.** Whichever the profile identifies:

```java
// Native compression contexts are freed on close(), not on garbage collection in any timely way.
try (var out = new ZstdOutputStream(sink)) {       // same rule for Deflater/Inflater: call end()
    payload.writeTo(out);
}
```

- Netty buffers: fix missing `release()` calls found with the leak detector (J38) and bound outbound buffering.
- Allocator fragmentation: keep `MALLOC_ARENA_MAX` low or ship jemalloc in the base image; consider periodic trimming (`jcmd <pid> System.trim_native_heap`, and the periodic-trim JVM option in recent update releases; verify availability for your JDK).
- 400 platform threads: ask why. Fewer threads, or virtual threads for blocking I/O, reduce both stack memory and arena count.

**Durable fix: the platform formula.**

```
heap_max = container_limit - (metaspace_cap + code_cache_cap + threads x stack + direct_cap
                              + GC overhead (~10% of heap) + native budget + safety margin (~10% of limit))
```

Publish it as a sizing calculator, default `MaxRAMPercentage` to about 60 for services with Netty or JNI, and require an explicit direct-memory cap.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Lower heap (`-Xmx` or percentage) | More room for non-heap; fast | More GC work; hides a leak for longer rather than fixing it | Immediately, with the investigation continuing |
| Raise the container limit | Stops the kills today | Cost; a leak will consume it | When the budget shows the workload legitimately needs it |
| Explicit caps (direct, metaspace, code cache) | Failures become JVM errors with diagnostics | A cap set too low causes its own outage (J37, J38) | Always; values from measurement |
| `MALLOC_ARENA_MAX=2` | Much less arena fragmentation | More allocator lock contention for malloc-heavy native code | Default for JVM containers on glibc |
| jemalloc or tcmalloc | Lower fragmentation, built-in heap profiling | Another dependency in the image | Services with significant native allocation |
| NMT always on (summary) | Continuous accounting, diffs without restart | Small CPU and memory overhead | Yes for services with native-memory history |
| Fewer or smaller thread stacks | Tens to hundreds of MiB | `StackOverflowError` risk in deep recursion | After measuring real stack depth |

### How the fix itself can fail

- **Shrinking the heap triggers heap exhaustion.** 2,400 MiB with a 1.9 GiB peak is 80% occupancy: GC frequency rises. Verify GC overhead and pause times after the change; if the live set does not fit, the pod needs a bigger limit.
- **Direct cap too small.** Netty fails with `OutOfMemoryError: Direct buffer memory` at peak (J38). Size from the measured peak with margin, and alert at 80%.
- **`MALLOC_ARENA_MAX` slows native code.** Compression in many threads now contends on two arenas. Measure throughput; jemalloc is the alternative.
- **`-Xss512k`** breaks a deeply recursive parser or serialiser. Test with production-shaped payloads.
- **NMT blind spot remains.** Everything looks fine in NMT and the pod still dies. Keep a `process RSS − NMT committed` gauge and alert on its growth.
- **Limits and requests differ.** With a request below the limit the node can be overcommitted, and the pod is then killed or evicted under node pressure even when it is within its own limit. For memory, set request equal to limit.

### Follow-ups

**1.** With typical sizes for this pod. Metaspace and compressed class space: class metadata, 120–250 MiB for a Spring/gRPC service. Code cache: JIT-compiled code, 60–150 MiB used, 240 MiB reserved by default. Thread stacks: 400 threads at the default 1 MiB reserved on Linux x64; resident is what has been touched, typically 40–100 MiB in total and up to 400 MiB in the worst case, plus GC and compiler threads. GC structures: card tables, remembered sets and marking bitmaps, roughly 5–10% of the heap, so 100–250 MiB. Direct buffers: Netty and gRPC pooled arenas, 100–500 MiB, bounded only by the maximum heap size unless configured. Symbol and string tables, compiler arenas and other internal allocations: 50–120 MiB with transient spikes during heavy compilation. Memory-mapped files: counted as file-backed resident memory when touched. Outside the JVM's control: `malloc` memory of JNI libraries (compression, TLS, native transports), the C allocator's own retained and fragmented memory, and kernel memory charged to the cgroup such as socket buffers.

**2.** NMT instruments the JVM's own allocation paths and reports, per category, reserved and committed memory, with a baseline/diff facility; in `detail` mode it adds call sites inside the JVM. That makes it authoritative for heap, metaspace, threads, code cache, GC, compiler, symbols and `Unsafe`-based allocations including direct buffers. It cannot see memory that does not pass through the JVM's allocator: `malloc`/`mmap` calls made by native libraries loaded through JNI, memory the C allocator has freed internally but not returned to the operating system, allocator metadata and fragmentation, and kernel-side memory. It also reports committed memory, not resident memory, so its total does not equal RSS in either direction. The way to use it is as one side of a subtraction: RSS minus NMT is the part that needs `pmap`, `smaps` and an allocator profiler.

**3.** To reduce lock contention, glibc's allocator creates multiple arenas and assigns threads to them; on 64-bit systems the default maximum is eight times the number of CPUs it detects (and it looks at the machine, not at the container's quota, so a pod on a 64-core node can have hundreds). Each arena grows in heaps of up to 64 MiB. Memory freed by one thread goes back to its arena, not to the kernel, and an arena can only shrink from its top, so a few long-lived allocations pin large free ranges. With 400 threads doing bursty native allocation the result is many partly empty arenas: RSS far above live native memory, growing slowly as fragmentation worsens. Mitigations: `MALLOC_ARENA_MAX=2` (or 4) to bound the number of arenas; replace the allocator with jemalloc or tcmalloc, which fragment less and return memory more readily; trim explicitly (`malloc_trim`, exposed as `jcmd <pid> System.trim_native_heap` on recent JDKs); and reduce native allocation churn at the source by reusing native contexts.

**4.** From a budget, not a single percentage. Measure the non-heap components for the service under peak load (NMT plus the RSS gap), cap each of the cappable ones, add a margin for native allocations and the kernel, and give the heap what remains: heap = limit − non-heap − margin. Set `-Xms` equal to `-Xmx` for latency-sensitive services so that committed heap is constant and failures show up at startup, not at 3 a.m. For a typical servlet service 70–75% works; for Netty/gRPC with JNI libraries it is nearer 50–60%. Set memory request equal to limit so the pod is not a candidate for node-pressure eviction, and alert on container working-set above 90% of the limit so the trend is seen days before the kill. Re-check when the JDK, the thread count or a native dependency changes.

**5.** Kernel kill: the evidence is outside the JVM (`OOMKilled`, exit code 137, `oom_kill` in `memory.events`, a kernel log line naming the process); the JVM logs nothing and produces no dump; the cause is total process memory, so the tools are NMT, `pmap`, `smaps` and allocator profiling, and the remedies are to fix native growth, cap non-heap areas, lower the heap or raise the limit. JVM error: the message names the exhausted area (`Java heap space`, `Metaspace`, `Direct buffer memory`, `unable to create native thread`); `-XX:+HeapDumpOnOutOfMemoryError` can capture state and `-XX:+ExitOnOutOfMemoryError` makes the process exit cleanly rather than limp on; the tools are heap dumps, histograms, JFR and class-loader statistics, and the remedy is specific to that area. A useful design goal follows: arrange the caps so that the JVM error always comes first, because it is the diagnosable one.

### What a weak answer misses

- Equates container memory with heap, or heap "used" with heap resident.
- Stops at NMT and does not know what NMT cannot see.
- Does not notice that the default direct-memory cap equals the heap size, making the JVM limits unreachable inside this container.
- Lowers `MaxRAMPercentage` and declares victory without finding the growing consumer.
- Never mentions the C allocator's arenas, which are a frequent cause in exactly this profile (many threads, JNI).

Related: J38 (direct buffer accounting and Netty leaks), J36 (metaspace growth), J37 (code cache sizing), J18 (heap-side leak finding), J21 (footprint levers and right-sizing), J03 (thread counts and stacks), J20 (requests versus limits).

---

## J17 — p99 spikes with no GC pause to blame

### The 60-second answer

A JVM stops all application threads at a safepoint, and a safepoint has two costs: the time for every thread to reach it (time-to-safepoint, TTSP) and the time of the operation performed while they are stopped. GC logs report mostly the second. `Reaching safepoint: 612 ms` says the operation was cheap and the wait was not: one thread took 612 ms to arrive, and every thread that had already stopped waited for it. A thread is late for one of three reasons: it is running compiled code with no safepoint poll in it (long counted loops, bulk array operations), it is blocked in the kernel while the JVM still considers it "running Java" or "in the VM" (a page fault on a memory-mapped file, a synchronous log write, a page being compacted or swapped in), or it is runnable but not being given a CPU (quota throttling, an overloaded node). The noisy disk neighbour points at the second group. I would identify the late thread with safepoint timeout diagnostics and a TTSP profile, then remove the cause: asynchronous JVM logging, logs and performance-data files off the contended disk, pre-touched and locked memory, and no blocking I/O on paths that cannot tolerate it. Separately I would rule out operating-system stalls that never appear in the safepoint log at all.

### Mechanism from first principles

**How a safepoint is reached.** The VM thread requests a safepoint by arming a poll that every Java thread checks. A thread stops depending on its state:

| Thread state | How it gets to the safepoint | Can it be late? |
|---|---|---|
| Running interpreted code | Checks between bytecodes | No |
| Running compiled code | At the next poll: method return, loop back-edge | Yes, if the code has no poll for a long time |
| In native code (JNI, blocked in a system call made from native) | Already counts as safe; blocks on return to Java | No |
| Blocked on a monitor, parked, sleeping | Already safe | No |
| In the VM (runtime code: class loading, logging, allocation slow path) | Stops at the next transition out of VM state | Yes, if it blocks in the kernel while in this state |
| Running Java code but descheduled or in a page fault | Cannot reach its poll until it runs again | Yes |

```
VM thread:  request safepoint ---------------------------------------> all stopped -> VM op (6 ms) -> resume
thread A:   ....poll -> stopped  |<------------ waiting ------------->|
thread B:   ....poll -> stopped  |<------------ waiting ------------->|
thread C:   page fault on a file-backed page, device queue is full .....returns -> poll -> stopped
                                 |<------ Reaching safepoint: 612 ms ->|
```

Threads A and B are frozen for the full 612 ms although nothing is wrong with them. That is why application logs show every thread freezing at the same instant.

**Total stall = TTSP + operation.** A GC log line reporting "Pause Young 8 ms" describes only the operation. A request that arrived just after the safepoint request waited 620 ms.

**What inflates TTSP.**

- *Compiled code without polls.* The JIT omits polls from counted `int` loops because they are assumed short. Modern JDKs bound this with loop strip mining (on by default with G1 and the concurrent collectors), so it is less common than it was, but bulk intrinsics (large `System.arraycopy`, `Arrays.fill`, array clone) and some long-running runtime calls still run to completion.
- *Page faults in Java state.* Reading a `MappedByteBuffer` whose page is not in memory, touching a heap page that was swapped out, touching memory that triggers transparent huge page compaction, or executing code from a class-data or library page that the kernel evicted: the thread is in the kernel waiting for disk or for memory compaction, and the JVM cannot tell.
- *Blocking in VM state.* JVM unified logging is synchronous by default: the thread that emits the line performs the `write`. If that write blocks, a thread in VM state cannot reach the safepoint, and a GC thread writing inside a pause extends the pause.
- *No CPU.* A runnable thread that the scheduler does not run cannot execute its poll. Quota throttling freezes every thread in the container until the next period.

**Why a busy disk blocks a "buffered" write.** A `write` to a file normally only copies into the page cache. It blocks when the kernel throttles the writer because too many pages are dirty, when the page being modified is under writeback, or when a filesystem journal commit is in progress. A batch job saturating the same device creates exactly those conditions, and stalls of hundreds of milliseconds are typical.

### Diagnosis

**Step 1: log every safepoint with its phases.**

```bash
-Xlog:safepoint*=info,gc*:file=/var/log/app/jvm.log:time,uptime,level,tags:filecount=10,filesize=100m
```

Illustrative JDK 17+ line (durations in nanoseconds):

```
[safepoint] Safepoint "G1CollectForAllocation", Time since last: 1840213441 ns,
            Reaching safepoint: 612004871 ns, At safepoint: 6211054 ns, Total: 618215925 ns
```

Classify each stall: long "Reaching" means a late thread; long "At safepoint" means a slow VM operation (the name tells you which); a stall in application metrics with no matching safepoint line means the JVM was not the one that stopped the threads.

**Step 2: name the late thread.**

```bash
-XX:+SafepointTimeout -XX:SafepointTimeoutDelay=200      # milliseconds; may need -XX:+UnlockDiagnosticVMOptions on some versions
```

When synchronisation exceeds the delay, the JVM prints the threads that had not stopped and their state. The exact wording differs between versions; the shape is:

```
# SafepointSynchronize::begin: Timeout detected:
# SafepointSynchronize::begin: Threads which did not reach the safepoint:
# "pricing-calc-3" #41 prio=5 tid=0x00007f... nid=0x2c1 runnable [0x00007f...]
#    java.lang.Thread.State: RUNNABLE          (thread state reported as _thread_in_Java or _thread_in_vm)
# SafepointSynchronize::begin: (End of list)
```

`_thread_in_Java` points to poll-free code or a page fault; `_thread_in_vm` points to a blocking call inside the runtime. async-profiler's time-to-safepoint mode (`--ttsp`) samples only during the synchronisation interval and gives the late thread's stack, including kernel frames: a page-fault or write path in the kernel frames settles it.

**Step 3: test the I/O hypothesis.**

```bash
iostat -x 1                          # device await and %util during the stall
cat /proc/pressure/io                # pressure stall information: "some"/"full" stall percentages
grep -E "Dirty|Writeback" /proc/meminfo
# GC pauses longer than 100 ms whose CPU time is under a quarter of their wall-clock time: waiting, not working
grep -o "User=[0-9.]*s Sys=[0-9.]*s Real=[0-9.]*s" jvm.log | tr -d 's' \
  | awk -F'[= ]' '$6 > 0.1 && ($2 + $4) < 0.25 * $6'
```

`User=0.02s Sys=0.00s Real=0.61s` on a pause is the signature of a GC thread blocked on something other than CPU. Stalls that line up with the batch job's write bursts, and that disappear when the log goes to an in-memory filesystem on one canary, confirm it.

**Step 4: rule out OS-level stalls.**

```bash
cat /sys/fs/cgroup/cpu.stat                       # nr_throttled, throttled_usec (cgroup v2)
cat /sys/kernel/mm/transparent_hugepage/enabled   # always | madvise | never
cat /sys/kernel/mm/transparent_hugepage/defrag
grep -E "compact_stall|thp_fault_alloc|pgmajfault|pswpin" /proc/vmstat
```

Run a hiccup meter (a thread that sleeps 1 ms in a loop and records how late it wakes). It sees every stall regardless of cause; subtracting the ones the safepoint log explains leaves the OS-level ones.

```
                         stall observed (hiccup meter / all threads frozen)
                                         |
                      matching line in the safepoint log?
                         /                              \
                       yes                               no  -> OS: CPU throttling, THP compaction,
                        |                                        swap, node overload, VM steal
          "Reaching" long or "At safepoint" long?
             /                         \
        Reaching                    At safepoint
            |                            |
   SafepointTimeout / --ttsp       which VM operation? User+Sys vs Real?
     /               \                 /                     \
 in_Java            in_vm         Real >> User+Sys         Real ~ User+Sys
 poll-free loop,    blocking      blocked (log write,      genuinely long op:
 page fault         runtime call  page fault, throttled)   GC, heap dump, redefine
```

### Fix

**Immediate mitigation.**

```bash
-Xlog:async                                   # JDK 17+: logging thread does the writes; messages may be dropped under pressure
-XX:AsyncLogBufferSize=4194304                # bytes; size for bursts
-Xlog:gc*,safepoint*:file=/dev/shm/jvm.log:time,uptime,level,tags:filecount=5,filesize=20m   # or a dedicated volume
-XX:+PerfDisableSharedMem                     # no memory-mapped perf-data file under /tmp (disables jstat/jps discovery)
-XX:+AlwaysPreTouch -Xms<same as Xmx>         # heap pages faulted in at startup, not during trading
```

And on the platform side: give the pods a dedicated disk or an I/O limit on the batch job (cgroup `io.max`), and use node anti-affinity to keep latency-critical pods away from batch workloads.

**Durable fixes, by cause.**

- *Application logging.* Asynchronous appenders with a bounded queue and a discard policy for low-priority events; a pricing thread must never perform file I/O.
- *Memory-mapped files on the hot path.* Pre-fault and lock them (`mlock`/`MAP_POPULATE` through the library in use), or read through a dedicated I/O thread and hand data to the pricing thread in memory.
- *Huge pages.* Set transparent huge pages to `madvise` with `-XX:+UseTransparentHugePages`, or use explicit huge pages (`-XX:+UseLargePages`) reserved at boot; with `AlwaysPreTouch` the compaction cost is paid at startup. Avoid `enabled=always` with aggressive `defrag` on latency-critical hosts.
- *Swap.* None for these pods (`memory.swap.max=0` or swap disabled on the node).
- *Poll-free code.* If the late thread is in a long loop or bulk copy, chunk the work; confirm loop strip mining is active (it is disabled with collectors that do not need it, such as Parallel).
- *CPU.* Remove throttling as a variable for this tier (J20).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `-Xlog:async` | JVM threads never block on log I/O | Log lines can be dropped under sustained pressure; slight delay | Default for latency-sensitive services on JDK 17+ |
| Logs on tmpfs | No disk dependency at all | Uses container memory; lost on restart unless shipped | With a log shipper and a size cap |
| `-XX:+PerfDisableSharedMem` | Removes a memory-mapped file write from the pause path | `jstat`, `jps` and tools that attach via the perf file stop working | When `/tmp` is on a real disk and cannot be moved |
| `AlwaysPreTouch` + fixed heap | No first-touch page faults or huge-page compaction during operation | Slower startup; memory is resident from the start | Low-latency tiers |
| Explicit huge pages | Predictable, fewer TLB misses | Capacity reserved on nodes, operational setup | Dedicated node pools |
| Dedicated nodes or I/O isolation | Removes the noisy neighbour | Cost, scheduling constraints | When the tier has a hard latency objective |
| Permanent safepoint logging | Every future stall is classifiable | Small log volume | Always |

### How the fix itself can fail

- **Dropped log lines.** Async logging discards when its buffer is full, which is most likely exactly during an incident. Size the buffer, and monitor the JVM's dropped-message notices.
- **tmpfs fills the container.** Logs in `/dev/shm` count against the memory limit (J16). Use rotation with a strict cap.
- **Pre-touch hides a memory limit problem.** All heap pages are resident from the first second; a pod that survived on lazily touched memory is now killed at startup. That is the correct time to find out, but plan for it.
- **Diagnostics left on.** `SafepointTimeout` with a low delay floods the log on a throttled pod. Keep the delay above the normal worst case.
- **Fixing one cause exposes the next.** After the I/O stall is gone, the largest remaining stall may be CPU throttling. Keep the hiccup meter and the safepoint log as permanent instruments and review the top stall causes regularly.
- **Disabling the perf file breaks tooling.** Runbooks that use `jstat` need replacing with JMX or JFR.

### Follow-ups

**1.** TTSP is the interval between the VM thread requesting a safepoint and the last Java thread stopping. Every other thread is already stopped and waiting, so it is pure stall. It is inflated by code that cannot or does not check the poll: compiled counted loops with large trip counts (bounded on modern JDKs by loop strip mining, which keeps a poll in an outer loop), bulk array copies and fills, and long-running runtime operations; by threads blocked in the kernel while still in Java or VM state, such as page faults on memory-mapped files, swapped-out pages, huge-page compaction on first touch, or a blocking write made from inside the runtime; and by threads that are runnable but not scheduled, because of quota throttling or CPU overcommit. Threads blocked in native code do not inflate it, which is why ordinary blocking socket I/O is harmless here.

**2.** Many. Thread dumps and anything that walks all stacks (`jstack`, `ThreadMXBean.dumpAllThreads`, some profilers and monitoring agents that call it every few seconds). Heap dumps and class histograms, which walk the heap while stopped and can take seconds to minutes (J18). Class redefinition and retransformation by agents. Deoptimisation events that must invalidate compiled code across threads. Code cache and inline-cache maintenance. Biased-lock revocation on older JDKs (biased locking was disabled by default in JDK 15 and later removed). Some JFR and JVMTI operations. A periodic cleanup safepoint on older versions. The safepoint log names the operation on each line, so an unexpected one (a thread dump every 10 s from a monitoring agent) is easy to spot. Newer JDKs do more work with per-thread handshakes instead of global safepoints, which is another reason to stay current.

**3.** Unified logging writes synchronously on the thread that logs. Inside a GC pause that thread is a GC or VM thread, so if the write blocks because the kernel is throttling dirty pages or the device is saturated, the world stays stopped: the pause is long in wall-clock time with almost no CPU used. If the thread is a Java thread executing runtime code, it is in VM state and cannot reach a safepoint until the write returns, which shows up as TTSP. Memory-mapped files behave similarly without any explicit I/O call: storing to a mapped page that is under writeback, or loading a page that is not in memory, blocks in a page fault. The JVM's own performance-data file (`hsperfdata`, memory-mapped under `/tmp`) is updated around safepoints and has caused multi-hundred-millisecond pauses on busy disks; application-level `MappedByteBuffer` use adds the same risk on Java threads. Remedies: `-Xlog:async`, logs on memory-backed or dedicated storage, `-XX:+PerfDisableSharedMem` or `/tmp` on tmpfs, and pre-faulted, locked mappings for hot-path files.

**4.** Transparent huge pages: with `enabled=always`, a page fault may try to allocate a 2 MiB page, and if memory is fragmented the kernel compacts memory synchronously inside the fault. The faulting thread stalls for tens to hundreds of milliseconds; if it is a Java thread, TTSP grows; if it is a GC thread touching new heap, the pause grows. Background collapsing of small pages into huge ones can also briefly block access to a range. The safe configuration is `madvise` plus the JVM opting in for the heap and pre-touching at startup, or explicitly reserved huge pages. Swap: a heap or stack page that was swapped out costs a disk read on access. A collector touches large parts of the heap, so one cycle can trigger thousands of major faults and turn a 10 ms pause into seconds. Latency-sensitive JVMs should run with no swap, and `pgmajfault` and `pswpin` counters should stay flat.

**5.** By where the stall is visible and how it is shaped. Throttling freezes every thread in the container, including non-Java processes, until the next quota period, so stalls are bounded by and aligned to the 100 ms period (several consecutive throttled periods are needed to produce 600 ms), and `nr_throttled`/`throttled_usec` in `cpu.stat` increase at the same timestamps. In the JVM logs it looks like a long TTSP or a pause whose real time far exceeds its CPU time, so the JVM logs alone cannot distinguish it from I/O blocking; the cgroup counters and CPU pressure information do. A JVM-internal stall has a named VM operation and, with timeout diagnostics, a named thread and stack, and the container's throttle counters do not move. The practical method is three time series on one chart: hiccup-meter stalls, safepoint log entries, and throttled time. A stall with throttling is a capacity or limits problem (J20); a stall with a safepoint entry and no throttling is the decision tree above; a stall with neither is memory management or the node.

### What a weak answer misses

- Looks only at GC pause durations and concludes the JVM is innocent.
- Knows TTSP exists but cannot say which thread states can be late and which cannot.
- Does not connect the shared disk to blocking writes or page faults inside the JVM.
- Has no way to see stalls that do not appear in JVM logs (no hiccup measurement, no cgroup or kernel counters).
- Proposes switching collectors, which does not shorten time-to-safepoint.

Related: J20 (CFS throttling and GC threads), J16 (memory limits, tmpfs accounting), J14 and J15 (pauses that are GC), J39 (safepoint bias in profilers), J18 (heap dumps and histograms as safepoint operations), J05 (CPU starvation of virtual threads).

---

## J18 — Old generation grows 1% a day

### The 60-second answer

A 40 GB heap dump is the last tool, not the first: it stops the JVM for minutes and produces a file few machines can open. A leak this slow is found with cheap, continuous signals. First, establish that it is a leak: plot heap occupancy after collection (the live set), not heap used; a leak rises without bound, a filling cache flattens. Second, find what is growing: class histogram differences taken days apart show which classes are accumulating. Third, find who holds them: JFR's old-object sampling keeps a sample of long-lived objects with their allocation stack traces and, when asked at dump time, the reference chain to a GC root, at negligible steady-state cost. The suspects in this code base are all things JFR and a histogram will name directly: listeners that are registered and never removed, JMX beans registered per connection and never unregistered, thread-local values on long-lived threads, and a cache bounded by count rather than by weight. One arithmetic check up front: 400 MB a day for nine days is 3.6 GB, about 9% of the heap, so if the service dies on day nine, the baseline live set is already near 36 GB. There are two problems here, a leak and a heap with no headroom.

### Mechanism from first principles

**Leak, in a garbage-collected runtime, means unintended reachability.** The collector frees whatever is not reachable from a root (thread stacks, static fields, JNI handles, the JVM's own tables). A leak is a chain of strong references from a root to objects the program will never use again. So the question is never "why isn't it collected" but "what path keeps it reachable", and the answer is always a container that grows: a map, a list, a registry.

**The four candidates and their chains.**

```
Listener registry      static EventBus -> CopyOnWriteArrayList -> Listener -> captured Session -> buffers
                       (registered per connection or per request; nobody deregisters)

JMX per connection     MBeanServer -> repository map -> ObjectName -> ConnectionMBean -> Connection
                       -> socket buffers, statement caches   (close() does not unregister)

ThreadLocal            Thread (pool, lives forever) -> ThreadLocalMap -> Entry.value -> per-request object
                       (set without remove; the key is weak, the value is strong)

Caffeine cache         Cache -> ConcurrentHashMap -> Node -> value
                       (maximumSize counts entries; if entries grow in size, bytes are unbounded;
                        or no bound at all, or keys without equals/hashCode so nothing ever hits)
```

**Why growth lands in the old generation.** Leaked objects by definition survive, so they are promoted. Old-generation occupancy after a completed marking cycle is the live set, and its trend is the leak rate.

**The numbers.**

```
growth            400 MB/day      = 16.7 MB/hour  = ~4.6 KB/second
heap              40 GB           -> 1% per day
9 days            3.6 GB of growth before failure
implied baseline  40 - 3.6 = ~36 GB live at day 0 (90% of the heap), or growth is not linear
```

At 4.6 KB/s the leak is invisible in any allocation profile (the service probably allocates hundreds of MB/s). That is why allocation profiling is the wrong tool and survivor-oriented tools are the right ones. If each leaked unit is, say, a 20 KB connection object graph, that is about 20,000 units per day, which should be matched against a business rate (connections opened, tenants onboarded, deploys of a rule set): the matching counter is usually the fastest pointer to the cause.

**Why a heap dump at this size is dangerous.** A dump is a safepoint operation that walks and writes the entire heap: tens of seconds to minutes with every thread stopped, liveness probes failing, a 40 GB file (containing customer data) on a disk that may not have room, and an analysis that needs a machine with tens of GB of memory. The class histogram has a lesser version of the same problem: the default form counts live objects only, which forces a full collection and a heap walk at a safepoint.

### Diagnosis

**Step 1: is it a leak?** Chart the live set: old-generation occupancy after each completed concurrent cycle, or the old pool's `CollectionUsage` from `MemoryPoolMXBean` (usage as of the last collection), over at least two weeks spanning restarts. Overlay request rate and the cache's size metric. Linear growth independent of cache size and proportional to some event rate is a leak.

**Step 2: what is growing?** Histograms a day apart, on one instance taken out of rotation for the minute it takes.

```bash
jcmd <pid> GC.class_histogram > /tmp/histo-$(date +%F).txt       # live objects only: triggers a full GC
# next day, same instance:
# columns: rank, #instances, #bytes, class name. Print classes that grew by more than 10 MB.
awk '$1 ~ /^[0-9]+:$/ { if (FNR == NR) base[$4] = $3;
                        else { d = $3 - base[$4]; if (d > 10485760) printf "%12d %s\n", d, $4 } }' \
    histo-day1.txt histo-day2.txt | sort -nr | head -25
```

When the hypothesis is right, a small group of application or library classes grows together by a few hundred MB, for example:

```
   181403648 [B
    96468992 com.acme.net.ConnectionStats
    71303168 javax.management.ObjectName
    40265318 java.util.concurrent.ConcurrentHashMap$Node
```

`ObjectName` growing with a connection-related class is the JMX leak; a listener class growing is the registry.

**Step 3: who holds them?** JFR old-object sampling, started without a restart:

```bash
jcmd <pid> JFR.start name=leak settings=profile maxage=48h maxsize=1g
# a day or more later, at a quiet time:
jcmd <pid> JFR.dump name=leak path-to-gc-roots=true filename=/tmp/leak.jfr
jfr print --events jdk.OldObjectSample /tmp/leak.jfr | less
```

Each event carries the object's type, its allocation time, the allocation stack trace, and (with `path-to-gc-roots=true`) the reference chain back to a root. Sort by allocation time: objects allocated a day ago that are still alive, whose chains all end at the same static field, are the leak. The output shape to look for is a chain such as `ConnectionStats <- ConnectionMBean <- ... <- DefaultMBeanServerInterceptor.repository <- ... <- (GC root: system class)`.

**Step 4: confirm with a cheap direct measure.** Each suspect has a size you can read without any heap tooling: MBean count (`MBeanServer.getMBeanCount()` exposed as a gauge), listener registry size, Caffeine `estimatedSize()` and eviction count, number of live connections. The one that grows in step with the heap is the cause.

**Step 5: only if needed, a heap dump**, following the procedure in follow-up 3.

### Fix

**Immediate mitigation.** A scheduled rolling restart every few days is honest mitigation while the cause is found; restarting in a controlled window is better than dying at peak. Add an alert on the live-set slope so the countdown is visible. If the baseline really is 36 GB, reduce the cache size or raise the heap now: 90% occupancy is a GC-overhead problem independent of the leak.

**Durable fix: make registration lifetimes explicit.** Every `register` returns a handle and every owner closes it.

```java
public final class ListenerRegistry<E> {
    private final Map<Long, Consumer<E>> listeners = new ConcurrentHashMap<>();
    private final AtomicLong ids = new AtomicLong();

    public Registration register(Consumer<E> listener) {
        long id = ids.incrementAndGet();
        listeners.put(id, listener);
        return () -> listeners.remove(id);            // idempotent
    }
    public int size() { return listeners.size(); }    // exported as a gauge
    public interface Registration extends AutoCloseable { @Override void close(); }
}
```

```java
// Per-connection JMX bean: unregister on close, and prefer aggregate metrics over a bean per connection.
final class TrackedConnection implements AutoCloseable {
    private final ObjectName name;
    TrackedConnection(MBeanServer server, long id) throws JMException {
        this.name = new ObjectName("com.acme:type=Connection,id=" + id);
        server.registerMBean(new ConnectionStats(this), name);
    }
    @Override public void close() {
        try { ManagementFactory.getPlatformMBeanServer().unregisterMBean(name); }
        catch (InstanceNotFoundException | MBeanRegistrationException ignored) { }
    }
}
```

```java
// Cache bounded by bytes, not entries, with statistics exported.
Cache<Key, Blob> cache = Caffeine.newBuilder()
    .maximumWeight(8L * 1024 * 1024 * 1024)
    .weigher((Key k, Blob v) -> v.sizeInBytes())
    .expireAfterAccess(Duration.ofHours(6))
    .recordStats()
    .build();
```

Thread-locals: `remove()` in `finally`, or replace context thread-locals with scoped values (J11) and cache thread-locals with a bounded pool (J03).

**Regression guard.** A soak test (hours at production-like connection churn) asserting that the post-collection live set and each registry gauge are flat; and a production alert on live-set growth per day.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Live-set trend from GC logs or JMX | Tells leak from cache; free; always on | Says nothing about what | First, always |
| Class histogram diff | Names the growing classes | Full GC and heap walk at a safepoint; no ownership information | One instance out of rotation, a day apart |
| JFR old-object sampling | Allocation stack and reference chain; can run for days | Sampled: may miss a leak of few large objects; chain search pauses at dump time | Default leak tool in production |
| Component gauges (registry sizes, MBean count, cache stats) | Direct confirmation, permanent regression signal | Needs code | Always, for every unbounded-capable container |
| Heap dump + dominator analysis | Complete truth | Long stop, huge file, data-protection handling | When sampling is inconclusive |
| Core dump, converted offline | Shortest freeze of the live process | Tooling friction, same file-size and privacy issues | Very large heaps where dump time is unacceptable |
| Scheduled restarts | Keeps the service up | Hides the defect; restarts have their own cost | Temporary only, with a deadline |

### How the fix itself can fail

- **Histogram on a serving instance.** A full collection plus heap walk on 40 GB freezes it for many seconds. Drain it first; never run it fleet-wide.
- **Chain search at dump time.** `path-to-gc-roots=true` traverses the heap at a safepoint. On a large heap this can take a long time; do it on a drained instance, and bound it with the old-object cutoff setting.
- **Sampling bias.** Old-object sampling favours what is allocated often and survives. A leak of a few very large arrays can be missed; the histogram catches those.
- **Weak listeners as a fix.** Holding listeners weakly makes them disappear when nothing else references them, including when they should still be active. Explicit deregistration is the fix; weak references are at most a backstop.
- **Cache weigher wrong.** A weigher that underestimates (ignores referenced graphs) leaves the cache unbounded in bytes. Validate it against measured heap per entry.
- **The guard is too coarse.** A soak test of 30 minutes cannot see 17 MB per hour. Run long enough that the expected leak exceeds measurement noise, or scale the leak by increasing churn.

### Follow-ups

**1.** It tells you which classes have gained instances and bytes between two points in time, in shallow size. That is enough to turn "the heap grows" into "there are 3 million more `ObjectName`s than yesterday". It does not tell you who references them, how much they retain (a small object can hold a large graph; the growth often shows mostly as `byte[]`, `Object[]` and map nodes, which are everybody's building blocks), or whether they are garbage awaiting collection unless you use the live-only form, which costs a full collection. It is also a stop-the-world heap walk, so on 40 GB it is an operation for a drained instance. Read it for co-moving groups: an application class, its container's node class and the arrays behind them growing in proportion point at one structure.

**2.** JFR samples allocations and keeps a fixed-size set of sampled objects that are still alive, replacing entries as objects die, so over time the set is dominated by long-lived objects. For each it records type, allocation time, allocating thread and stack trace; when the recording is dumped with `path-to-gc-roots=true`, it also searches for the reference chain from a root to each sampled object. So without a heap dump you learn where the surviving objects were created and what is holding them. Steady-state overhead is very low (a sample per allocation-buffer event and a small fixed queue), which is why it can stay on for days. The cost is at dump time: finding root chains requires a heap traversal at a safepoint, whose length depends on heap size and the configured cutoff. Limits: it is a sample, so absence of evidence is not proof; and chains through large shared containers can be truncated.

**3.** Procedure. Choose one instance; remove it from load balancing and wait for in-flight work to drain. Relax or disable its liveness probe so the orchestrator does not kill it mid-dump. Make sure the target volume has more free space than the heap. Dump live objects only, compressed: `jcmd <pid> GC.heap_dump -gz=1 /dumps/app.hprof.gz` (compression and parallel-dump options depend on JDK version; check `jcmd <pid> help GC.heap_dump`). For the shortest freeze, take a core dump with `gcore` and convert it offline with `jhsdb jmap --binaryheap --core`. Treat the file as production data: encrypted transfer, restricted access, deletion date. Analyse on a large-memory machine with Eclipse Memory Analyzer in headless mode (`ParseHeapDump.sh app.hprof org.eclipse.mat.api:suspects`), which builds the indexes once and writes a leak-suspects report; then use the dominator tree and "path to GC roots excluding weak and soft references" on the top dominators. Two dumps a few days apart, compared, are far more informative than one.

**4.** Shape, bound and correlation. A cache warming up follows a saturating curve: growth slows as the hit rate rises and stops when the size or weight limit starts evicting; its own metrics (entry count, weight, evictions) track the heap. A leak is linear or follows an event counter, has no bound, and the cache's metrics are flat while the heap rises. Tests: compute the cache's maximum footprint from its configuration and compare with the observed growth; watch eviction count (non-zero and rising means the cache is at steady state, so further growth is something else); on a canary, invalidate the cache and force a collection: if the live set returns to baseline the growth was the cache. Beware the hybrid: a cache bounded by entry count whose entries grow, or whose keys never match, behaves exactly like a leak.

**5.** Softly reachable objects are cleared at the collector's discretion, in practice only as memory gets tight, and always before an `OutOfMemoryError`. A soft-reference cache therefore makes the heap look as if it is leaking: occupancy climbs toward the maximum and stays there, GC works harder, and the real live set is hidden. If the growth were soft references the service would not die of heap exhaustion, so here they are a confounder to exclude (heap analysis tools can exclude soft and weak paths). They are a poor caching policy for a 40 GB latency-sensitive heap; prefer an explicit bound. Weak references do not keep their referent alive, so they do not leak the referent, but the structures around them can: `WeakHashMap` entries whose values strongly reference their own keys never clear; `ThreadLocalMap` holds keys weakly and values strongly, so a discarded `ThreadLocal` on a pool thread leaves its value reachable until that map slot is reused; and reference queues that nobody drains accumulate. When reading reference chains, look for the first strong link, and distrust any "it's weak, so it's fine" argument about a map.

### What a weak answer misses

- Reaches for a heap dump immediately on a 40 GB production heap.
- Watches heap used rather than post-collection live set, and so cannot tell a leak from a cache or from garbage awaiting collection.
- Uses allocation profiling to find a 4.6 KB/s leak under hundreds of MB/s of normal allocation.
- Does not notice that 3.6 GB of growth killing a 40 GB heap implies a 90% baseline.
- Fixes the instance of the leak without adding size gauges and a soak test for the class of bug.

Related: J16 (when the growth is outside the heap), J36 (class-loader and metaspace leaks), J38 (direct-memory leaks), J03 and J11 (thread-locals on long-lived and short-lived threads), J17 (safepoint operations that stall the JVM), J39 (JFR in production).

---

## J19 — One collector does not fit three workloads

### The 60-second answer

A collector is a position on a three-way trade between pause time, throughput and footprint, and the three services sit at three different corners. The 8 GB matching gateway with a 5 ms p99.9 target needs concurrent compaction: generational ZGC, with the heap sized so the live set is well under half and with CPU reserved for the collector. The 200 GB nightly job cares only about total run time: Parallel GC, which has the cheapest barriers and uses every core during its pauses, and whose long pauses are irrelevant to a batch job. The 900 services at 512 MB and 0.5 CPU are a footprint problem: with fewer than two CPUs the JVM already selects Serial GC by itself, and that is the right answer, since concurrent GC threads have no spare core to run on and Serial has the smallest native overhead. The platform default should therefore be a rule, not one collector: Serial for small containers, G1 for the general multi-core service, ZGC and Parallel as explicit opt-in profiles, every choice written explicitly in the launch flags so that ergonomics cannot change it silently, and every service able to override with evidence.

### Mechanism from first principles

**What each collector does while the application waits.**

| Collector | Young collection | Old collection | Compaction | Barriers on application code | Typical pause |
|---|---|---|---|---|---|
| Serial | Stop-the-world, 1 thread | Stop-the-world mark-compact, 1 thread | Stop-the-world | Card mark on reference stores | ms to hundreds of ms, grows with heap |
| Parallel | Stop-the-world, N threads | Stop-the-world, N threads | Stop-the-world | Card mark | tens of ms young; seconds to minutes full on huge heaps |
| G1 | Stop-the-world, N threads, sized to a pause goal | Concurrent marking + incremental "mixed" evacuation pauses | Incremental, stop-the-world | Pre-write (marking) + post-write (remembered sets) | tens to low hundreds of ms |
| ZGC (generational) | Concurrent | Concurrent | Concurrent | Load barrier + store barrier | under 1 ms, independent of heap size |
| Shenandoah | Concurrent (generational mode in recent JDKs) | Concurrent | Concurrent | Load-reference + marking barriers | low single-digit ms |

**Where the costs come from.** Pauses scale with whatever is done while stopped: Serial and Parallel copy and compact everything while stopped; G1 copies a chosen subset; ZGC and Shenandoah only scan roots. Throughput is lost to barriers (extra instructions on every reference load or store), to concurrent threads competing for CPU, and to memory: concurrent collectors need more free space because the application keeps allocating during the cycle, and ZGC cannot use compressed pointers. Footprint outside the heap grows with collector sophistication: remembered sets, marking bitmaps, forwarding tables.

```
                         low pause
                            /\
                           /  \        ZGC, Shenandoah: pay CPU and memory to get here
                          /    \
                         /  G1  \      G1: middle of the triangle, tunable toward either side
                        /        \
       high throughput /__________\ small footprint
          Parallel                    Serial
```

You can have two corners cheaply and the third only by spending hardware. That is the whole selection argument; the rest is arithmetic per workload.

**Workload (a): 8 GB, 5 ms p99.9.** G1 young pauses on an 8 GB heap are typically 5–30 ms and mixed pauses longer, so G1 cannot meet 5 ms at the 99.9th percentile except by luck. Generational ZGC's pauses are well under 1 ms. The risk moves to allocation stalls (J15), so the sizing rule is: live set at most about 40–50% of the heap and enough cores that the concurrent threads are not starved.

**Workload (b): 200 GB, total run time.** The quantity to minimise is application CPU time plus GC CPU time. Parallel GC has the lowest per-operation barrier cost and no concurrent bookkeeping, and when it collects it uses all cores. A full collection of 200 GB may stop the job for a minute or more; over a multi-hour run that is acceptable as long as full collections are rare, which means sizing the young generation generously so that temporary data dies there.

**Workload (c): 512 MB, 0.5 CPU, times 900.** With a 0.5 CPU limit the JVM sees one processor. Its "server-class machine" test (at least two processors and roughly 1.8 GB of memory) fails, and it selects Serial GC. That is appropriate: one GC thread, no concurrent phase to starve, and the smallest native footprint. Fleet arithmetic matters here: if G1's extra native structures and threads cost even 30–50 MiB per JVM at this size (an estimate; measure it), 900 services × 3 replicas × 40 MiB is about 108 GiB of memory for no benefit. Serial's full collection of a 512 MB heap is typically tens to a few hundred milliseconds, stretched further when the 0.5 CPU quota throttles it (J20).

**The same reasoning as numbers.** These are planning figures to be replaced by measurements, not specifications:

| | (a) gateway, 8 GB | (b) batch, 200 GB | (c) small, 512 MB × 900 |
|---|---|---|---|
| What is scarce | Tail latency (5 ms at p99.9) | Core-hours | Memory and CPU per instance |
| Budget for a pause | Under 1 ms, or the target is gone | Minutes are fine | A few hundred ms occasionally |
| Requests affected by a 20 ms pause every 2 s | 1% of requests arrive during a pause: p99 is touched, p99.9 is broken | Not applicable | Usually acceptable |
| Cost of a 10% throughput loss | One extra pod in ten | A 6-hour job runs 36 minutes longer | 0.05 CPU per instance, 45 CPUs across 900 |
| Cost of 40 MiB extra native memory | Irrelevant | Irrelevant | About 35 GiB for each replica of the 900 services |
| Choice | Generational ZGC | Parallel | Serial |

The third row is why "G1 with a 5 ms pause goal" is not an answer for (a): with a pause every two seconds, even pauses of 20 ms put one request in a hundred behind a pause, and the 99.9th percentile is determined entirely by pause length.

**What I would refuse.** Setting ZGC as the fleet default because its pause numbers look best: on 0.5 CPU its concurrent threads compete with the only application thread, and it costs memory in every one of 900 services. Leaving the choice to ergonomics: the collector then depends on a resource limit that application teams edit without thinking about GC. And tuning collectors per service by hand as the first move: profiles first, per-service flags only with evidence.

### Diagnosis

How to find out what is actually running and whether it suits the workload.

```bash
# What did ergonomics choose?
java -XX:+PrintFlagsFinal -version 2>/dev/null | grep -E "Use(Serial|Parallel|G1|Z|Shenandoah)GC |ParallelGCThreads|ConcGCThreads|MaxHeapSize"
java -Xlog:gc+init -version                    # collector, heap sizes, CPUs seen, GC thread counts
jcmd <pid> VM.flags | tr ' ' '\n' | grep -E "GC|Heap"
kubectl exec <pod> -- sh -c 'jcmd 1 VM.info | grep -iE "container|active_processor|garbage"'
```

On a workload (c) pod the output shows `UseSerialGC = true` although nobody set it; on the same image with a 2-CPU limit and 2 GB it shows `UseG1GC = true`. That flip, caused by a resource-limit change in a deployment manifest, is the surprise.

Per workload, the metric that decides:

| Workload | Primary signal | Where to read it | Looks wrong when |
|---|---|---|---|
| (a) gateway | Pause distribution and allocation stalls; request p99.9 | `-Xlog:gc*,safepoint*`, JFR `jdk.GCPhasePause`, `jdk.ZAllocationStall` | Any stall; pauses above 1 ms; GC CPU crowding out the application |
| (b) batch | Wall-clock run time; GC share of CPU | `-Xlog:gc*` totals, `-Xlog:gc+cpu`, job duration | GC above roughly 10% of CPU; repeated full collections |
| (c) small services | Container memory, CPU throttling, full-collection pause | RSS versus limit, `cpu.stat`, `Pause Full` lines | Full collections every few seconds (heap too small), throttling during GC |

### Fix

The "fix" here is the standard: one launch profile per class, set through the base image, with explicit flags.

```bash
# Profile "latency" — workload (a). JDK 25: ZGC is generational; on JDK 21-22 add -XX:+ZGenerational.
-XX:+UseZGC -Xms8g -Xmx8g -XX:+AlwaysPreTouch
-Xlog:async -Xlog:gc*,safepoint*:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=50m
# Pod: whole CPUs (request = limit, 4+), memory limit = heap + measured non-heap (J16). Live set <= ~4 GB.

# Profile "batch" — workload (b).
-XX:+UseParallelGC -Xms200g -Xmx200g -XX:+AlwaysPreTouch -XX:+UseNUMA
-XX:+UseLargePages                       # or -XX:+UseTransparentHugePages with THP in madvise mode
# Young generation sized from the job's temporary-data volume; verify few full collections in the log.

# Profile "small" — workload (c). State explicitly what ergonomics would pick anyway.
-XX:+UseSerialGC -XX:MaxRAMPercentage=60 -XX:TieredStopAtLevel=1    # last flag optional: less code cache and JIT CPU
-Xss512k -XX:+ExitOnOutOfMemoryError

# Profile "standard" — the platform default for services with >= 2 CPUs and >= 2 GB.
-XX:+UseG1GC -XX:MaxRAMPercentage=65 -XX:MaxGCPauseMillis=200
```

```yaml
# Base image entrypoint selects the profile from a deployment label, with a per-service override.
env:
  - name: JVM_GC_PROFILE          # small | standard | latency | batch
    value: "standard"
  - name: JAVA_TOOL_OPTIONS       # appended last; service-specific overrides win and are visible in review
    value: ""
```

The base image refuses to start a profile whose preconditions do not hold, so that a profile cannot silently outlive a resize:

```bash
#!/bin/sh
# entrypoint fragment: sanity-check the profile against what the JVM will actually see
# (Linux) -XshowSettings:system prints the container metrics the JVM detected, including "Effective CPU Count"
cpus=$(java -XshowSettings:system -version 2>&1 | awk -F': *' '/Effective CPU Count/ {print $2}')
case "$JVM_GC_PROFILE" in
  latency) [ "${cpus:-0}" -ge 4 ] || { echo "latency profile needs >= 4 CPUs, JVM sees ${cpus:-?}" >&2; exit 64; } ;;
  small)   [ "${cpus:-1}" -le 1 ] || echo "WARN: small (Serial) profile on $cpus CPUs; consider 'standard'" >&2 ;;
esac
```

The output format of `-XshowSettings:system` is not a stable interface, so pin the parsing to the JDK versions in the image and test it in the image build.

Why G1 as the default for the standard class: it degrades gradually across a wide range of heap sizes and allocation patterns, keeps compressed pointers below 32 GB, has moderate overhead, and is the collector most Java services are tested against. It is rarely the best at anything and rarely terrible, which is what a default should be.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Serial | Smallest footprint, no GC threads to schedule | Single-threaded stop-the-world; pauses grow with heap | Under 2 CPUs or heaps of a few hundred MB |
| Parallel | Highest throughput | Long full pauses; no pause control | Batch, offline computation |
| G1 | Balanced; pause goal; robust default | Tens-of-ms pauses; moderate barrier and memory overhead | General services with 2+ CPUs, 2–32 GB heaps |
| Generational ZGC | Sub-millisecond pauses at any heap size | More CPU and memory headroom; no compressed pointers; allocation stalls if under-provisioned | Hard tail-latency targets with resources to match |
| Shenandoah | Low pauses and compressed pointers | Not in every vendor's build; less operational familiarity | Low-pause need on medium heaps where the build includes it |
| One collector for everyone | Simple story | Wrong for at least two of the three workloads | Never as a fleet rule |

### How the fix itself can fail

- **A profile outlives its assumptions.** A "small" service is given 2 CPUs and 4 GB but keeps the Serial profile and now has multi-second full collections. Guardrail: the base image warns or fails startup when the profile's preconditions (CPU count, heap size) do not match the container.
- **ZGC without headroom.** Opting into the latency profile without changing memory and CPU produces allocation stalls that are worse than G1's pauses (J15). The profile is granted with a sizing review, and stall count is an alert.
- **Parallel on a job with a large live set.** If the old generation fills during the run, each full collection is minutes. Detect from the first night's log and move that job to G1.
- **Flag drift across JDK versions.** Flags are removed or change meaning (`ZGenerational` from JDK 24). The profiles are versioned with the JDK and tested at startup in CI for each supported version.
- **Overrides multiply.** Two years later every service has custom flags. Overrides need a recorded reason and are reviewed at each JDK upgrade.
- **`JAVA_TOOL_OPTIONS` ordering.** Later options win; a service override can silently contradict the profile (two collectors selected is a startup error). Validate the final command line in CI.

### Follow-ups

**1.** Three sources. Barriers: concurrent collectors need the application to cooperate on every reference load (ZGC, Shenandoah) or store (G1's marking and remembered-set barriers; generational ZGC's store barrier), so every such operation carries extra instructions and sometimes a slow path; stop-the-world collectors need only a simple card mark. Concurrent threads: marking and relocation run on cores the application could have used, and their work is less cache-efficient than doing it in one stopped burst. Memory: more free headroom is needed because allocation continues during the cycle, floating garbage survives until the next cycle, and ZGC's uncompressed pointers enlarge every object with references, which costs cache misses as well as bytes. The size depends heavily on workload and JDK version; a planning range of roughly 5–15% throughput relative to Parallel is common for G1 and somewhat more CPU for fully concurrent collectors, but I would quote only numbers measured on the workload in question.

**2.** Serial. The JVM classifies the environment as server-class only if it sees at least two processors and about 1,792 MB of memory; otherwise it chooses Serial GC. In a container the processor count comes from the cgroup CPU limit, so 0.5 CPU becomes one processor, and 512 MB is below the memory threshold as well. People are surprised for three reasons: "G1 is the default since JDK 9" is only true on server-class machines; the same image behaves differently when someone changes a limit from 1 to 2 CPUs; and a single processor also changes other ergonomics (a common pool with one thread, fewer JIT compiler threads). It is a reasonable choice for this workload, but it should be chosen explicitly so that it is visible and stable. A second surprise worth checking is heap size: without flags the default maximum heap is a quarter of container memory, so a 512 MB pod gets a heap near 128 MB unless a percentage or `-Xmx` is set.

**3.** Shenandoah is a concurrent compacting collector with goals similar to ZGC's. Its distinguishing points are that it works with compressed pointers, so it is attractive for low-pause needs on heaps below 32 GB where footprint matters, and that it gained a generational mode in recent releases (experimental in JDK 24, a product feature in JDK 25). The practical constraint is distribution: it is not included in every vendor's JDK builds, so the platform's JDK choice decides whether it is available. I would offer it as an alternative in the latency class where ZGC's memory overhead is the obstacle, not as a default. Parallel GC is for throughput where pauses do not matter: batch jobs, offline analytics, build and test workloads. It is also a reasonable choice on small multi-core containers that want lower overhead than G1 and can tolerate occasional long pauses, though Serial or G1 usually cover those cases.

**4.** Compare old and new on the same traffic at the same time (canary and control behind the same load balancer), not before and after. Metrics: application latency at p99 and p99.9 and error rate, because that is the objective; GC pause distribution and maximum, and for concurrent collectors allocation stall count and duration; time-to-safepoint; GC CPU share and total CPU per request; throughput per core at saturation, from a load test; heap occupancy after collection and allocation rate; process resident memory, since collectors differ in native overhead; and full-collection count. Period: at least one full weekly cycle including the peak, any batch windows and a deployment, because warm-up and deploy behaviour differ between collectors; for batch, several complete runs. Define the acceptance criteria before the test (for example: p99.9 not worse, CPU per request within +5%, zero stalls, memory within budget).

**5.** As a platform change with rings and an escape hatch. Classify services automatically by CPU limit and heap size and compute the proposed profile. Find and list services that already set a collector explicitly and leave them alone. Ship the change through the base image behind a flag that defaults to the current behaviour, then enable by ring: platform-owned and low-risk services first, then about 1%, 10%, 50% and the rest, with a soak period of at least several days per ring. Within each service, canary a fraction of pods and compare against the rest using the metrics above, with automatic rollback on objective burn, stall or full-collection alerts, or memory growth. Publish a dashboard per ring, a one-line override for owners, and a freeze around peak business periods. For workload (c) specifically, making Serial explicit changes nothing at runtime, so the first ring is a no-op that validates the mechanism; the real risk is in services whose class changes, and those go last.

### What a weak answer misses

- Names a collector per workload without connecting the choice to what each collector does while the application is stopped.
- Does not know that small containers get Serial by ergonomics, or that a limit change flips the collector.
- Chooses ZGC for the gateway without sizing live set and CPU, importing the allocation-stall failure mode.
- Ignores fleet arithmetic: per-JVM native overhead multiplied by 900 services.
- Has no validation criteria and no rollout or override mechanism; treats the default as a decree.

Related: J14 (G1's failure modes), J15 (ZGC headroom and stalls), J16 (non-heap memory per collector), J20 (processor count and GC threads in containers), J21 (footprint levers across a fleet), J40 (GC default changes during JDK upgrades), J35 (warm-up differences).

---

## J20 — A 2-CPU limit and 40 ms pauses that become 400 ms

### The 60-second answer

A CPU limit of 2 is not "two cores". It is a quota of 200 ms of CPU time per 100 ms period, enforced by the Completely Fair Scheduler (CFS), and it is shared by every thread in the container. A stop-the-world collection with 16 GC threads on a 64-core node really does run on 16 cores, so it spends the whole 200 ms quota in 12.5 ms of wall-clock time. The kernel then throttles the container: every thread, GC and application alike, is frozen for the remaining 87.5 ms of the period, with the JVM still inside its pause. A collection that needs about 640 ms of CPU therefore takes three to four periods: 300–400 ms, exactly what is observed. In staging, with no limit, the same work ran on 16 real cores in 40 ms. Two corrections are needed, and it matters to state both. Thread counts must match the quota: remove the `ParallelGCThreads=16` override and let the JVM size itself from the container's processor count, which also governs the common pool, JIT threads and library event loops. And expectations must match the quota: the staging pause was bought with 16 cores, and two CPUs' worth of quota cannot reproduce it, so either the collection work shrinks or the service gets more CPU. For latency-sensitive JVMs my policy is CPU request sized to real need and either no CFS limit or whole dedicated cores, never a small quota on a large node.

### Mechanism from first principles

**CFS bandwidth control.** `limits.cpu: 2` becomes quota 200,000 µs per 100,000 µs period (cgroup v2 `cpu.max` = `200000 100000`). Every thread in the cgroup draws from the same quota. When it is used up, all of the cgroup's threads are removed from the run queues until the next period begins. It is a budget on consumption, not a cap on parallelism: on a 64-core node the container can run on 64 cores at once, for 3 ms.

**The arithmetic for this pause.**

```
Staging (no limit):   16 GC threads x 40 ms            = up to 640 ms of CPU, wall-clock 40 ms

Production (quota 200 ms CPU per 100 ms period), CPU needed W = 640 ms:

period:      |---- 100 ms ----|---- 100 ms ----|---- 100 ms ----|---- 100 ms ----|
GC threads:  |##..............|##..............|##..............|#
              ^ 16 threads burn 200 ms of quota in 12.5 ms
                ^^^^^^^^^^^^^^ throttled 87.5 ms: every thread frozen, world still stopped
CPU done:        200 ms           400 ms           600 ms          640 ms  (after 2.5 ms more)

wall-clock = 3 x 100 ms + 2.5 ms  ~= 303 ms
+ up to ~100 ms more if the application had already spent this period's quota when the pause began
=> 300-400 ms                                                  (the scenario's numbers)
```

**What matching the thread count does and does not fix.** With two GC threads the same 640 ms of CPU would still need 320 ms of wall-clock time. So the honest statement is that the pause is CPU-bound and the quota is the constraint. Fewer threads still help, for three reasons. Total work shrinks: parallel GC threads spend CPU on coordination (work stealing, spinning while waiting for work, termination protocols) that grows with thread count, so `W` with 2 threads is materially less than `W` with 16; how much is workload-specific and has to be measured. The burn becomes smooth: two threads consume exactly the quota rate, so the pause is not extended by freezes, and the application is not left in debt afterwards. And concurrent GC work (refinement, marking), which runs alongside the application, stops triggering throttling of request threads. The rest of the gap to 40 ms can only be closed by doing less work per pause (a smaller young generation, less survivor copying) or by more CPU.

**Where the JVM's processor count comes from and what hangs off it.**

```
cgroup CPU quota / period (rounded up), cpuset size, host CPUs
                     |
                     v   min of these  (or -XX:ActiveProcessorCount=N)
        Runtime.availableProcessors() / os::active_processor_count()
                     |
   +-----------------+---------------+----------------+-------------------+
   v                 v               v                v                   v
 GC selection     ParallelGCThreads  ConcGCThreads   JIT compiler      ForkJoinPool.commonPool,
 (Serial if < 2)  N if N <= 8, else  ~ (Parallel     threads           virtual-thread carriers,
                  8 + (N-8)*5/8      + 2) / 4                          Netty/gRPC event loops, ...
```

With the 2-CPU limit the JVM computes 2 processors and would choose 2 parallel GC threads and 1 concurrent thread. Without any limit on a 64-core node it would compute 64 and choose 8 + 56 × 5/8 = 43 parallel GC threads. The explicit `-XX:ParallelGCThreads=16` overrides the container-aware value; it was presumably tuned on a machine where 16 cores were real. Dependent defaults follow it: G1's concurrent threads become (16 + 2) / 4 = 4 and its refinement threads default to the parallel count, so there are also far too many concurrent GC threads competing with the application for 200 ms per period.

### Diagnosis

1. **Confirm throttling and its timing.**

```bash
kubectl exec <pod> -- cat /sys/fs/cgroup/cpu.max        # "200000 100000"
kubectl exec <pod> -- cat /sys/fs/cgroup/cpu.stat
#   nr_periods 884213
#   nr_throttled 91377            <- climbing
#   throttled_usec 6120443112
```

```promql
rate(container_cpu_cfs_throttled_periods_total{pod=~"svc-.*"}[5m])
  / rate(container_cpu_cfs_periods_total{pod=~"svc-.*"}[5m])          # fraction of periods throttled
```

   A throttled fraction above a few percent with average CPU usage well under the limit is the signature of bursts, not of sustained load.

2. **Read the CPU accounting on the GC lines** (`-Xlog:gc*,gc+cpu`):

```
production:  GC(812) Pause Young (Normal) (G1 Evacuation Pause) 3100M->1210M(4096M) 341.207ms
             GC(812) User=0.62s Sys=0.03s Real=0.34s        <- (User+Sys)/Real ~ 1.9: capped at 2 CPUs
staging:     GC(455) User=0.58s Sys=0.02s Real=0.04s        <- ratio ~ 15: sixteen cores really used
```

   The ratio (User + Sys) / Real is the effective parallelism the pause achieved. A value near the CPU limit with many more GC threads configured proves the quota, not the collector, set the duration.

3. **See what the JVM believes.**

```bash
jcmd 1 VM.flags | tr ' ' '\n' | grep -E "ParallelGCThreads|ConcGCThreads|G1ConcRefinementThreads|ActiveProcessorCount|CICompilerCount"
kubectl exec <pod> -- java -Xlog:os+container=info,gc+init -version
#   ... container support detected, active processor count: 2
#   [gc,init] CPUs: 2 total, 2 available
#   [gc,init] Parallel Workers: 16          <- the override
```

4. **Count runnable threads against the quota.** `ps -L -o tid,comm,pcpu -p 1 | sort -k3 -nr | head -30` during load: GC workers, compiler threads, event loops and pool workers. Anything sized for 16 or 64 processors is a burst source.

5. **Correlate.** Plot pause duration against per-period throttling. Pauses clustering near multiples of 100 ms are the fingerprint of quota freezes.

### Fix

**Immediate mitigation.** Remove the override so that GC threads follow the container, and if the earlier problem that motivated 16 threads returns, treat it as a CPU-capacity question.

```bash
# remove: -XX:ParallelGCThreads=16
# optional, to make the intent explicit and independent of future limit edits:
-XX:ActiveProcessorCount=2
-Xlog:gc*,gc+cpu,safepoint*:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=10,filesize=50m
```

**Durable fix: give the JVM CPUs that exist.** Two acceptable shapes for a latency-sensitive service:

```yaml
# Shape A — no CFS quota; honest request; JVM told how many CPUs to plan for.
resources:
  requests: { cpu: "4", memory: "6Gi" }
  limits:   { memory: "6Gi" }                 # memory limit only
env:
  - name: JAVA_TOOL_OPTIONS
    value: "-XX:ActiveProcessorCount=4"       # without it the JVM would size for all 64 node cores
```

```yaml
# Shape B — dedicated whole cores (kubelet CPU manager policy "static", Guaranteed QoS).
resources:
  requests: { cpu: "4", memory: "6Gi" }
  limits:   { cpu: "4", memory: "6Gi" }       # integer, request == limit -> exclusive cpuset of 4 cores
# The JVM sees 4 processors from the cpuset; threads cannot burst beyond 4 cores, so the quota is never hit.
```

**Reduce the work per pause.** If pauses must be short on few CPUs, the collection must be smaller: a lower pause goal lets G1 shrink the young generation (more frequent, shorter pauses), and reducing allocation and survivor volume reduces copying. Verify with the `User` time per pause, which is the CPU the collection actually needs.

**Make staging representative.** Performance tests run with the production CPU shape, or their numbers are not used for pause expectations.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| GC threads equal to the CPU limit | No quota bursts; predictable pauses | Pauses limited to quota rate; not as short as on many cores | Any JVM that keeps a CFS limit |
| Raise the CPU limit | More quota per period: shorter pauses, less throttling | Cost; larger bursts on a shared node | When `User` time per pause shows the collection simply needs more CPU |
| No CPU limit, request only, `ActiveProcessorCount` set | No throttling at all; bursts served from idle node capacity | No hard isolation: depends on honest requests and node headroom; noisy neighbours | Latency-sensitive services on well-managed nodes |
| Static CPU manager, whole cores | Real cores, no throttling, best cache behaviour | Integer CPUs only; lower bin-packing density; node configuration | Strict latency tiers |
| Smaller young generation or lower pause goal | Less work per pause | More frequent pauses, lower throughput | When CPU cannot be added |
| Concurrent collector | Short pauses by design | Its concurrent threads need CPU continuously; on 2 CPUs it competes directly with the application | Only with CPU headroom (J15, J19) |
| Longer CFS period or burst allowance | Fewer throttle events for bursty work | Longer worst-case freezes; node-level setting; not universally available | Cluster-wide decision by the platform team |

### How the fix itself can fail

- **Removing the limit without setting the processor count.** The JVM now sees 64 processors: 43 GC threads, a 63-thread common pool, large event-loop groups, more memory for per-thread structures. Always pair "no limit" with `-XX:ActiveProcessorCount`.
- **`ActiveProcessorCount` drifts from the manifest.** Someone raises the request to 8 and the flag still says 4. Generate the flag from the resource spec in the deployment template rather than hand-writing it.
- **Requests set too low.** Without a limit, CPU under contention is shared in proportion to requests. A service requesting 500m and using 4 cores will be squeezed exactly when the node is busy. Requests must reflect p95 usage, and the cluster needs enforced headroom.
- **Fractional values.** A limit of 1.5 is rounded up to 2 processors by the JVM, so two always-runnable threads will be throttled. A limit below 1 gives one processor, which selects Serial GC and a single-threaded common pool (J19, J30).
- **The earlier problem returns.** The 16 threads were added for a reason (long pauses on a larger machine, perhaps). With 2 threads on a large heap, pauses may be too long: that is a signal the service needs more CPU, not more threads.
- **Other bursty pools remain.** GC was only the most visible. JIT compilation at startup and oversized application pools cause the same pattern; check throttling during warm-up (J35).

### Follow-ups

**1.** At startup the JVM detects the cgroup (v1 or v2) and derives a processor count from the CPU quota divided by the period, rounded up, limited by the cpuset if one is assigned and by the host's CPU count. Older releases also derived a count from CPU shares (the request); that was removed in later releases and update versions, so behaviour for "request only" pods differs by JDK update: check `-Xlog:os+container` on the version in use. `Runtime.availableProcessors()` returns this number. A great deal depends on it: whether the machine is "server-class" and therefore which collector is the default; parallel and concurrent GC thread counts; JIT compiler thread counts; the common `ForkJoinPool` parallelism (processors minus one), used by parallel streams and by `CompletableFuture` async methods without an executor; the virtual-thread scheduler's parallelism; and library defaults such as Netty and gRPC event-loop counts and various "cores × 2" pool sizes.

**2.** Because the quota limits CPU time, not concurrency. Sixteen runnable threads consume 16 ms of quota per millisecond, so the 200 ms allowance is gone 12.5 ms into the period and the kernel freezes the whole container for the other 87.5 ms. During a stop-the-world pause that means the application is stopped and the collector is not running either. Progress is 200 ms of CPU per 100 ms regardless of thread count, but with 16 threads it comes as a short burst and a long freeze, the total CPU needed is higher because of parallel coordination overhead, and after the pause the application's own threads may start in an exhausted period. The concurrent phases are affected the same way: four concurrent threads plus sixteen refinement threads spend quota that request-handling threads then do not have, so throttling appears even outside pauses.

**3.** It overrides the JVM's computed processor count with a fixed number; everything derived from the count follows, and `Runtime.availableProcessors()` returns it. Uses: when there is no CPU limit and the JVM would otherwise size for the whole node; when the automatically derived value is not what you want (a fractional limit rounded up, or a JDK version whose container detection behaves differently); to keep behaviour identical across environments with different limits; and for reproducing production ergonomics on a developer machine or in CI. It does not restrict the process to that many CPUs. It is a sizing hint, so it must be kept consistent with the actual entitlement, and it is preferable to hand-tuning individual thread-count flags because it keeps all processor-derived sizes aligned.

**4.** Requests are a scheduling guarantee and a proportional share under contention; limits are a hard quota enforced by throttling. For latency-sensitive Java services: set the memory request equal to the memory limit, always. For CPU, set the request to what the service needs at peak (around its p95 usage plus GC and JIT bursts), and avoid a CFS quota: either no CPU limit, with `ActiveProcessorCount` set to the request and node-level headroom enforced by the platform, or whole dedicated cores through the static CPU manager with request equal to limit. Do not run small fractional limits on large nodes for such services. Where limits are mandatory (multi-tenant clusters, cost controls), make them whole numbers, generous relative to the request, and alert on the throttled-period ratio. Batch and background workloads can keep limits. The policy also requires that requests are honest, which means reviewing them against actual usage.

**5.** Inside the JDK: the common `ForkJoinPool` (and therefore `parallelStream()` and executor-less `CompletableFuture` async calls), the virtual-thread scheduler's carrier pool, JIT compiler threads, G1's concurrent refinement threads, and parallel reference processing. In common libraries: Netty event-loop groups (twice the processor count by default) and anything built on it such as gRPC and reactive HTTP clients and servers; Reactor's parallel scheduler; default worker counts in several HTTP servers and asynchronous clients; and application code that writes `Runtime.getRuntime().availableProcessors() * 2`. Some defaults are not processor-derived (Tomcat's 200 request threads, HikariCP's pool of 10), and those need explicit sizing against the quota too. The audit is a thread dump grouped by name prefix compared with the CPU entitlement: any pool of runnable, CPU-consuming threads larger than the entitlement is a throttling source.

### What a weak answer misses

- Describes the limit as "2 cores" and cannot explain how 16 threads run at all, or why the pause quantises to 100 ms periods.
- Says "set GC threads to 2" and promises 40 ms again, without noticing that the staging pause consumed sixteen cores.
- Fixes GC threads only and leaves the common pool, JIT threads and event loops sized for a different machine.
- Removes the CPU limit without `ActiveProcessorCount`, so the JVM sizes itself for 64 cores.
- Has no policy position on requests and limits, and no throttling metric in the service's dashboards.

Related: J05 (CPU-bound work and CFS throttling with virtual threads), J17 (telling throttling from safepoint stalls), J19 (ergonomic collector choice in small containers), J30 (common pool size on small containers), J15 (concurrent GC threads need real CPU), J35 (JIT warm-up under a quota).
