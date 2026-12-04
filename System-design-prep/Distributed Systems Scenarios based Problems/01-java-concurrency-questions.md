# 01 — Questions: Modern Java & Concurrency (J01–J40)

**Self-test sheet. No answers here.**
Answers: `01-java-concurrency-answers-part1.md` (J01–J10), `-part2.md` (J11–J20), `-part3.md` (J21–J30), `-part4.md` (J31–J40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** virtual threads (J01–J08), Structured Concurrency and Scoped Values (J09–J13), garbage collection and memory (J14–J21), lock-free programming and the Java Memory Model (J22–J28), executors, `CompletableFuture` and liveness failures (J29–J34), JVM internals and tooling (J35–J40).

---

## Virtual threads

### J01 — Throughput collapses after enabling virtual threads

**Scenario.** A Spring Boot 3.2 order service on JDK 21 (8 vCPU pods) switched to `spring.threads.virtual.enabled=true`. In load tests at 3,000 req/s throughput is *lower* than with the old 200-thread Tomcat pool, CPU sits at 15%, and p99 goes from 180 ms to 4 s. Every request calls a legacy SOAP client that wraps its HTTP call in a `synchronized` block and an Oracle JDBC driver from 2021.

**Ask.** Explain exactly what is happening inside the JVM and how you would prove it before changing anything.

**Follow-ups**
1. What is the carrier pool size here, and why does CPU stay low while the service is saturated?
2. Which tools show the pinned frames on JDK 21, and what do you look for in the output?
3. You cannot modify the SOAP library. Give three options and rank them.
4. Someone proposes `-Djdk.virtualThreadScheduler.parallelism=200`. What does that do, and why is it or isn't it acceptable?
5. Does the answer change on JDK 25? What can still pin there?

**Senior answer:** identifies pinning from `synchronized`, replaces with `ReentrantLock` where possible, knows the tracing flag.
**Staff answer:** explains mount/unmount and why a monitor held across a blocking call captures the carrier, quantifies capacity (8 carriers × blocking time), separates pinning from pool exhaustion, gives a migration policy per dependency (upgrade JDK, isolate on a platform pool, bound concurrency), and defines a pre-production gate that detects pinning.

### J02 — Virtual threads took the database down

**Scenario.** After moving to virtual threads, a pricing service handled a marketing spike of 12,000 concurrent requests without any thread-pool rejection — and then PostgreSQL (max_connections 500, six pods with HikariCP `maximumPoolSize=40`) started returning errors, Hikari logged `Connection is not available, request timed out after 30000ms` for thousands of requests, and a downstream inventory service that has no rate limit fell over with 8,000 open connections from this service.

**Ask.** The old thread pool was doing a job nobody noticed. What was it, and how do you put that protection back deliberately?

**Follow-ups**
1. Where exactly do you place concurrency limits now, and with what primitive?
2. 12,000 virtual threads are parked waiting on Hikari for 30 s. What is the user-visible effect, and what should the timeout be?
3. How do you size the limit for the inventory call when you do not own that service?
4. Semaphore vs bulkhead library vs a bounded platform executor: what are the differences in failure behaviour?
5. How do you shed load at the front door instead of queueing inside the JVM?

**Senior answer:** adds semaphores around the downstream calls and lowers the Hikari timeout.
**Staff answer:** frames the thread pool as an implicit admission controller, replaces it with explicit per-dependency concurrency limits plus front-door load shedding, reasons about queue time vs deadline, and makes limits observable and tied to downstream capacity contracts.

### J03 — Heap usage doubles after the virtual-thread migration

**Scenario.** A document-rendering API (JDK 21, 6 GB heap, G1) moved from a 300-thread pool to one virtual thread per request. Under the same load the live set grew from 1.8 GB to 4.5 GB and young GCs tripled. A heap histogram taken without forcing a collection shows 60,000 `byte[65536]` instances and 60,000 `SimpleDateFormat` objects, allocated through `ThreadLocal` initialisers. The team also uses a JSON library whose buffer recycler is thread-local.

**Ask.** Why did a pattern that was an optimisation become a leak-shaped problem, and what do you replace it with?

**Follow-ups**
1. Is this actually a leak? When does the memory get released?
2. What replaces a per-thread buffer cache when threads are short-lived and numerous?
3. How do virtual-thread stacks themselves show up in the heap, and how does that change GC behaviour?
4. Which common libraries have had this problem, and how would you audit 40 dependencies for it?
5. `InheritableThreadLocal` is used for the request context. What does that cost here?

**Senior answer:** spots thread-local caching, removes or replaces it with immutable/shared instances.
**Staff answer:** distinguishes thread-locals used as caches from those used as context, moves caches to bounded object pools or allocation, context to Scoped Values, explains stack-chunk objects on the heap, and sets a fleet-wide audit and guideline.

### J04 — "JDK 24 fixed pinning, revert the ReentrantLock rewrites"

**Scenario.** Your platform team spent a quarter replacing `synchronized` with `ReentrantLock` in shared libraries for JDK 21. The fleet is now moving to JDK 25. A principal on another team says the rewrites should be reverted because `synchronized` no longer pins, and that the `jdk.tracePinnedThreads` gate in CI can be deleted.

**Ask.** What is true, what is not, and what is your decision?

**Follow-ups**
1. What exactly changed in the monitor implementation, and from which release?
2. Which situations still pin a virtual thread on JDK 25?
3. Are there behavioural or performance differences between `ReentrantLock` and `synchronized` that matter for the decision?
4. What replaces the CI gate now that the old system property is gone?
5. Libraries must support consumers on JDK 17, 21 and 25 simultaneously. What is the guidance?

**Senior answer:** knows the JEP removed monitor pinning and that native frames still pin.
**Staff answer:** gives a cost-based decision (do not churn working code, stop mandating rewrites), lists residual pinning cases, replaces the gate with a JFR-event-based check, and writes guidance for multi-JDK libraries.

### J05 — CPU-bound work on virtual threads starves the service

**Scenario.** A thumbnail service on JDK 25 (4 vCPU) runs each request on a virtual thread. Resizing a large image takes 400 ms of pure CPU. When 20 large images arrive together, health checks and small requests time out for seconds, although average CPU is "only" 100% of 4 cores and no thread is blocked on I/O.

**Ask.** Explain the scheduling behaviour that causes this and redesign the execution model.

**Follow-ups**
1. Are virtual threads time-sliced? What does a virtual thread have to do to give up its carrier?
2. Where should CPU-bound work run, and how do you size that pool?
3. How do you keep the liveness probe healthy while the service is saturated — and should you?
4. Would `Thread.yield()` inside the resize loop be a reasonable fix?
5. How does this interact with a 4-CPU Kubernetes limit and CFS throttling?

**Senior answer:** moves CPU work to a fixed platform pool sized to cores.
**Staff answer:** explains cooperative scheduling on a ForkJoinPool, separates I/O and CPU execution with explicit queue bounds and admission control, and treats probe design and throttling as part of the same capacity model.

### J06 — 400,000 hung requests and an empty thread dump

**Scenario.** A gateway on JDK 21 stops responding. `jstack` shows about 30 threads, all idle. Heap is growing. Metrics say 400,000 requests are in flight. The on-call engineer concludes "no threads are stuck" and restarts; it recurs the next day.

**Ask.** How do you find out what 400,000 virtual threads are waiting on?

**Follow-ups**
1. Which command produces a dump that includes virtual threads, and how is its structure different?
2. A classic dump prints "Found one Java-level deadlock". What are the limits of deadlock detection with virtual threads on JDK 21?
3. How do you make this diagnosable *before* the incident — which metrics and JFR events?
4. The dump is 2 GB of JSON. How do you analyse it quickly?
5. The root cause is a `ReentrantLock` held by a thread waiting on a response that never comes. What design rule was broken?

**Senior answer:** knows `jcmd Thread.dump_to_file` and looks for the common blocking frame.
**Staff answer:** builds an observability plan (in-flight gauges per dependency, JFR, grouped stack analysis), knows the detection gaps, and fixes the class of bug: no lock held across remote calls, every wait has a deadline.

### J07 — "We limit load with a pool of 200 virtual threads"

**Scenario.** In a design review a team shows `Executors.newFixedThreadPool(200, Thread.ofVirtual().factory())` and a second, shared `newCachedThreadPool` of virtual threads injected everywhere. Their reasoning: "pools are how we have always limited concurrency, and virtual threads are cheaper."

**Ask.** Review this design. What would you approve, reject, and propose instead?

**Follow-ups**
1. Why is pooling virtual threads an anti-pattern, in terms of what a pool is for?
2. What does `newVirtualThreadPerTaskExecutor()` give you that the pooled version does not?
3. They rely on the pool's queue for backpressure. What is the replacement?
4. How do thread names, MDC and metrics tags work when threads are never reused?
5. Where *is* a platform thread pool still the right tool?

**Senior answer:** says "do not pool virtual threads, use a semaphore."
**Staff answer:** explains pooling as resource-sharing vs concurrency limiting, replaces it with per-task threads plus explicit limits per resource, and addresses the observability and lifecycle consequences.

### J08 — Rewrite 60 WebFlux services onto virtual threads?

**Scenario.** Your organisation has 60 Spring WebFlux services written over five years. Debugging is painful, onboarding is slow, and stack traces are useless. A director asks whether to migrate everything to Spring MVC on virtual threads now that the fleet is on JDK 25. Some services stream server-sent events to 200,000 clients; others are simple CRUD with R2DBC.

**Ask.** Give a recommendation with criteria, not a slogan.

**Follow-ups**
1. Which workloads still favour a reactive stack, and why?
2. What do you lose in backpressure semantics when you go from `Flux` to blocking code?
3. What is the migration risk in the R2DBC → JDBC move specifically?
4. How do you compare the two on memory per connection and tail latency, and how would you measure it?
5. How do you sequence the migration and decide when to stop?

**Senior answer:** virtual threads for request/response, keep reactive for streaming.
**Staff answer:** classifies services by workload shape, quantifies cost and risk, defines migration and stop criteria, and addresses team skills and the long-term cost of two paradigms.

---

## Structured Concurrency and Scoped Values

### J09 — Fan-out endpoint keeps working after the client has gone

**Scenario.** A product page endpoint calls price, stock, reviews and recommendations in parallel using `CompletableFuture.supplyAsync` and `allOf(...).get(800, MILLISECONDS)`. When one dependency is slow the endpoint returns 504 at 800 ms, but traces show the other three calls and the slow one continue for up to 30 s. During an incident, orphaned calls reached 25,000 and exhausted the HTTP client's connection pool.

**Ask.** Why does a timeout not stop the work, and how do you restructure this so it does?

**Follow-ups**
1. What does `CompletableFuture.cancel(true)` actually do to the running task?
2. Rewrite the fan-out with `StructuredTaskScope`. What guarantees does it give at the closing brace?
3. Cancellation is delivered as an interrupt. Which calls in your stack ignore interrupts, and what then?
4. The API is a preview feature. Would you ship it? What is the fallback design without it?
5. How does the thread dump differ between the two designs during an incident?

**Senior answer:** knows futures are not cancelled by `get` timing out; adds per-call timeouts.
**Staff answer:** explains the missing parent–child relationship, uses scoped lifetimes so no subtask outlives the request, deals with non-interruptible calls, and makes a reasoned decision on preview APIs.

### J10 — A preview API changed under you between LTS releases

**Scenario.** Twelve services adopted `StructuredTaskScope.ShutdownOnFailure` on JDK 21 with `--enable-preview`. The JDK 25 upgrade fails to compile: scopes are now opened with a static factory and policies are expressed as `Joiner`s. One team wants to pin those services to JDK 21 until the API is final; another wants a company wrapper library.

**Ask.** Decide the upgrade path and the policy for preview features going forward.

**Follow-ups**
1. What does `--enable-preview` bind you to at the class-file level?
2. Map the JDK 21 idioms (`ShutdownOnFailure`, `ShutdownOnSuccess`) to the JDK 25 API.
3. Is a wrapper library a good idea? What does it cost?
4. What is the operational risk of leaving 12 services on an older LTS?
5. Write the one-paragraph policy you would publish.

**Senior answer:** ports the code to the new API.
**Staff answer:** understands preview class-file coupling, weighs wrapper vs direct use vs avoidance, and sets a clear org policy with ownership and exit criteria.

### J11 — Tenant context leaks between requests

**Scenario.** A multi-tenant SaaS stores `tenantId` in a `ThreadLocal`, set by a servlet filter. Twice this quarter a customer saw another tenant's data. Investigation shows work handed to an `@Async` executor and to `parallelStream()` ran with a stale tenant from a previous task on a reused pool thread. A fix using `InheritableThreadLocal` made it worse.

**Ask.** Explain each failure path and design context propagation that cannot leak.

**Follow-ups**
1. Why did `InheritableThreadLocal` make it worse with pooled threads?
2. How do Scoped Values change the lifetime and mutability model?
3. How does a `ScopedValue` reach subtasks in a `StructuredTaskScope`, and what about a plain executor?
4. Logging MDC and tracing context have the same problem. What is the unified approach?
5. What defence in depth belongs in the data layer so a propagation bug cannot become a data leak?

**Senior answer:** clears the thread-local in `finally`, adds a task decorator.
**Staff answer:** treats it as a security incident class, moves to bounded-lifetime immutable context, covers all async hand-offs, and adds data-layer enforcement (row-level security, tenant-scoped connections) plus tests that prove isolation.

### J12 — Hedged reads that will not die

**Scenario.** To cut tail latency, a read path sends the same query to two replicas and takes the first response. After rollout, replica load rose 2.1× instead of the expected 1.05×, and connection pools on the replicas fill during incidents. The losing request is "cancelled", yet database sessions show it running to completion.

**Ask.** Design hedging that actually reduces tail latency without doubling load.

**Follow-ups**
1. When should the second request be sent, and how do you choose that delay?
2. How do you express "first success wins, cancel the rest" with structured concurrency?
3. A JDBC query is blocked in a socket read. What does interrupting the thread do, and how do you really cancel it?
4. What stops hedging from amplifying an overload?
5. Which operations must never be hedged?

**Senior answer:** hedges after a p95 delay and cancels the loser.
**Staff answer:** ties the hedge delay to observed percentiles, enforces a hedge budget, implements real cancellation (statement cancel, HTTP/2 reset), and restricts hedging to idempotent reads.

### J13 — Partial results under a deadline

**Scenario.** A search aggregator queries 12 shards with a 300 ms budget. Product wants "return whatever arrived by 250 ms, mark the response partial, but fail if fewer than 9 shards answered or if the pricing shard is missing". The current code is 200 lines of latches and atomics with a known race that occasionally returns results after the response was sent.

**Ask.** Design the concurrency structure and the completion policy.

**Follow-ups**
1. How would you implement this policy as a custom joiner or equivalent?
2. How does the remaining deadline propagate to each shard call and beyond it?
3. What happens to subtasks still running when you return partial results?
4. How do nested scopes behave when an inner fan-out fails?
5. How do you test the timing-dependent paths deterministically?

**Senior answer:** uses a timeout and collects completed futures.
**Staff answer:** separates policy from mechanism, guarantees no subtask outlives the response, propagates deadlines end to end, and tests with controllable clocks and fake shards.

---

## Garbage collection and memory

### J14 — Two-second G1 pauses on a 32 GB heap

**Scenario.** A feed-ranking service (JDK 17, G1, `-Xmx32g`, `MaxGCPauseMillis=200`) shows pauses of 1.5–2.5 s several times an hour. GC logs contain `Pause Young (Concurrent Start) (G1 Humongous Allocation)`, `to-space exhausted` and an occasional `Pause Full`. The service deserialises protobuf batches of 10–40 MB and keeps a 12 GB on-heap cache.

**Ask.** Read these symptoms and give the causal chain and the fix order.

**Follow-ups**
1. What makes an object humongous, and what does that cost G1?
2. What is to-space exhaustion and why does it lead to a Full GC?
3. Which flags would you change first, and what would you change in the code instead?
4. Is 200 ms a goal or a guarantee? What does G1 trade to chase it?
5. Would ZGC fix this? What would it cost?

**Senior answer:** raises region size, lowers IHOP, increases heap.
**Staff answer:** reconstructs the chain (humongous allocation → fragmentation → evacuation failure → Full GC), fixes allocation shape in code first, tunes with evidence from logs, and evaluates collector change with a headroom and CPU budget.

### J15 — Allocation stalls after moving to ZGC

**Scenario.** A bidding service moved from G1 to generational ZGC on JDK 21 (`-Xmx16g`, 8 vCPU). Max pause dropped from 120 ms to under 1 ms, but at peak the p99.9 is worse: logs show `Allocation Stall` lasting 40–300 ms, and CPU is 20% higher. Allocation rate at peak is 2.5 GB/s; live set is 9 GB.

**Ask.** Why does a "pauseless" collector produce stalls, and what are your options?

**Follow-ups**
1. What is an allocation stall, mechanically?
2. How much headroom does a concurrent collector need, and how do you compute it here?
3. What do `SoftMaxHeapSize` and the concurrent GC thread count do?
4. On JDK 21 generational mode is opt-in. What changes in JDK 23 and later?
5. When is G1 simply the better choice?

**Senior answer:** increases heap and GC threads.
**Staff answer:** models allocation rate vs concurrent cycle time vs free headroom, reduces allocation at the source, sizes heap and CPU together, and states when the latency gain is not worth the cost.

### J16 — OOMKilled with the heap at 60%

**Scenario.** Pods with a 4 GiB memory limit and `-XX:MaxRAMPercentage=75` are OOMKilled (exit code 137) every few days. Heap usage never exceeds 1.9 GB of the 3 GB maximum and there is no `OutOfMemoryError` in the logs. The service uses Netty, gRPC, 400 platform threads and a native compression library.

**Ask.** Account for the memory, and explain how you would find the consumer that is growing.

**Follow-ups**
1. List every non-heap memory area in a JVM process and its typical size here.
2. What does Native Memory Tracking show, and what can it not see?
3. How do glibc malloc arenas inflate RSS, and what are the mitigations?
4. What is the right way to set heap size relative to a container limit?
5. Kernel OOM kill vs JVM `OutOfMemoryError`: how do the diagnostics and remedies differ?

**Senior answer:** knows about metaspace, direct buffers and thread stacks; lowers `MaxRAMPercentage`.
**Staff answer:** builds a full RSS budget, uses NMT plus `pmap`/jemalloc profiling for what NMT cannot see, fixes the growing area, and standardises a memory-sizing formula for the platform.

### J17 — p99 spikes with no GC pause to blame

**Scenario.** A low-latency pricing engine shows 300–800 ms stalls a few times an hour. GC logs show pauses under 10 ms. Application logs show all threads freezing at the same instant. Safepoint logging reports `Reaching safepoint: 612 ms`. The pods share nodes with a batch job that writes heavily to the same disk as the GC log.

**Ask.** What can stop every thread in a JVM other than garbage collection, and how do you find which one this is?

**Follow-ups**
1. What is time-to-safepoint and what kinds of code inflate it?
2. Which VM operations other than GC require a safepoint?
3. How can synchronous GC logging or memory-mapped files cause whole-JVM stalls?
4. What role can transparent huge pages or swap play?
5. How do you tell a JVM stall from a CPU-throttling stall?

**Senior answer:** enables safepoint logging and finds the long TTSP.
**Staff answer:** has a decision tree for stop-the-world vs OS-level stalls (safepoints, I/O in log writes, page faults, THP compaction, CFS throttling) and the tooling to separate them.

### J18 — Old generation grows 1% a day

**Scenario.** A long-running service restarts every nine days with heap exhaustion. Heap is 40 GB; a full heap dump takes the pod out for minutes and cannot be opened on a laptop. Old gen grows about 400 MB per day. The code uses a Caffeine cache, a hand-rolled listener registry, `ThreadLocal`s and a library that registers JMX beans per connection.

**Ask.** Find the leak without a 40 GB heap dump.

**Follow-ups**
1. What does a class histogram diff tell you, and what does it not?
2. How does JFR's old-object sampling help, and what is its overhead?
3. If you must take a dump, how do you do it safely and analyse it?
4. How do you distinguish a leak from a cache that has simply not reached steady state?
5. What do soft and weak references do to this picture?

**Senior answer:** takes histograms over time and finds the growing class.
**Staff answer:** uses low-overhead continuous tools first, reasons about reference chains and GC roots, has a safe dump procedure, and adds a regression guard (soak test, growth alert).

### J19 — One collector does not fit three workloads

**Scenario.** You are asked to set the default GC for the platform. Three representative services: (a) an 8 GB order-matching gateway with a 5 ms p99.9 target, (b) a 200 GB nightly aggregation job where only total run time matters, (c) 900 small services with 512 MB heaps and 0.5 CPU.

**Ask.** Choose a collector and key settings for each, and justify the default.

**Follow-ups**
1. What is the throughput cost of concurrent collectors, and where does it come from?
2. What does the JVM pick by default in workload (c), and why might that surprise people?
3. Where does Shenandoah fit, and Parallel GC?
4. How do you validate a GC choice — which metrics over what period?
5. How do you roll a GC change across 900 services safely?

**Senior answer:** ZGC for latency, Parallel for batch, G1 or Serial for small.
**Staff answer:** reasons from pause, throughput and footprint trade-offs with numbers, knows ergonomics in small containers, and defines an evidence-based rollout with per-service override.

### J20 — A 2-CPU limit and 40 ms pauses that become 400 ms

**Scenario.** A service runs with `resources.limits.cpu: 2` on 64-core nodes. Young GC pauses that take 40 ms in staging (no limit) take 300–400 ms in production. `container_cpu_cfs_throttled_periods_total` is climbing. Someone "fixed" an earlier problem with `-XX:ParallelGCThreads=16`.

**Ask.** Explain the interaction between the JVM's view of CPUs, GC threads and the CFS quota.

**Follow-ups**
1. How does the JVM compute available processors in a container, and what depends on that number?
2. Why do 16 GC threads make a 2-CPU quota worse?
3. What does `-XX:ActiveProcessorCount` do, and when would you use it?
4. Requests vs limits: what is your policy for latency-sensitive Java services?
5. Which other pools are sized from the processor count?

**Senior answer:** reduces GC threads to match the limit.
**Staff answer:** explains quota exhaustion within a 100 ms period by parallel bursts, aligns all processor-derived sizing, and sets a platform policy on CPU limits for JVMs.

### J21 — Cut the memory bill by 20% without changing code

**Scenario.** Finance wants a 20% memory reduction across 500 JVM services now on JDK 25. Heap histograms show that across the fleet 35–45% of live objects are under 32 bytes (boxed numbers, small DTOs, map nodes). Someone proposes enabling compact object headers everywhere; someone else proposes shrinking every heap by 20%.

**Ask.** Build the plan: what you would enable, measure and refuse.

**Follow-ups**
1. What is in an object header today, and what does the compact layout change?
2. What are the constraints and risks of turning it on?
3. Which other levers reduce footprint (compressed oops thresholds, string deduplication, collector choice, heap sizing policy)?
4. Why is "shrink every heap by 20%" dangerous, and how would you right-size instead?
5. How do you prove the saving and catch regressions?

**Senior answer:** knows the flag and estimates savings.
**Staff answer:** quantifies expected gain from object-size distribution, pilots with canaries and GC/latency guardrails, right-sizes from live-set data, and reports savings in cost terms.

---

## Lock-free programming and the Java Memory Model

### J22 — The lock-free stack that loses nodes

**Scenario.** A buffer pool uses a hand-written Treiber stack with `AtomicReference<Node> head` and recycles `Node` objects to avoid allocation. Under 64-thread load, once every few hours two callers receive the same buffer and corrupt each other's data. It never reproduces in unit tests.

**Ask.** Name the bug, show the interleaving and fix it.

**Follow-ups**
1. Why is this problem rare in garbage-collected code and what made it possible here?
2. Compare fixes: no recycling, `AtomicStampedReference`, a lock.
3. How do you test for it — which tools find it reliably?
4. What is the performance cost of each fix under contention?
5. Would you have approved a hand-written lock-free structure in the first place?

**Senior answer:** identifies ABA and adds a version stamp.
**Staff answer:** shows the exact interleaving, explains why node reuse reintroduces ABA, weighs fixes against measured contention, uses a concurrency stress harness, and questions the need for custom lock-free code.

### J23 — Metrics counters that throttle a 64-core machine

**Scenario.** After moving to 64-core hosts, throughput scales only to 18 cores' worth. A profile shows 30% of CPU in `AtomicLong.incrementAndGet` inside a metrics library called on every request, with high cache-miss counts. All request threads update the same six counters.

**Ask.** Why does an "uncontended, lock-free" counter become the bottleneck, and what do you do?

**Follow-ups**
1. What happens at the cache-coherence level during a CAS on a shared line?
2. How does `LongAdder` avoid it, and what does it give up?
3. When is `LongAdder` the wrong choice?
4. Six `AtomicLong` fields sit in one object. What extra problem is that?
5. How would you verify the fix with hardware counters?

**Senior answer:** replaces `AtomicLong` with `LongAdder`.
**Staff answer:** explains cache-line ownership transfer and CAS retry storms, the striping trade-off (cheap writes, expensive and non-atomic reads), false sharing between adjacent fields, and validates with `perf` data.

### J24 — False sharing in a ring buffer

**Scenario.** A single-producer single-consumer queue passes 20 million messages per second on one machine and 6 million on a newer one with more cores. The producer's `tail` and the consumer's `head` are adjacent `volatile long` fields. `perf c2c` reports heavy HITM on one cache line.

**Ask.** Explain the slowdown and fix the layout.

**Follow-ups**
1. Why does performance depend on which cores the two threads run on?
2. What are the options for padding in Java, and which survive JVM field reordering?
3. What does `@Contended` require to work in application code?
4. What else in this design should be cached locally to cut cross-core traffic?
5. How would you benchmark this honestly?

**Senior answer:** pads the fields onto separate cache lines.
**Staff answer:** explains MESI invalidation, layout control techniques and their fragility, caching of the opposite index, and a JMH plus hardware-counter methodology.

### J25 — Works on x86, breaks on Graviton

**Scenario.** After migrating from x86 to ARM instances, a service throws rare `NullPointerException`s from a lazily initialised singleton holding routing rules. The code is classic double-checked locking without `volatile`. A second bug: a `boolean running` flag loop that occasionally never exits.

**Ask.** Explain both bugs using the Java Memory Model, not folklore.

**Follow-ups**
1. What can another thread observe of a partially constructed object, and why?
2. What do `volatile` and `final` fields each guarantee?
3. Why did x86 hide the bug?
4. List the safe publication idioms and when to use each.
5. How do you find this class of bug across a large codebase?

**Senior answer:** adds `volatile`, or uses the holder idiom.
**Staff answer:** reasons with happens-before, explains hardware memory-ordering differences and JIT hoisting, and proposes static analysis, stress tests on weak-memory hardware and review rules.

### J26 — `computeIfAbsent` froze the cache

**Scenario.** A price cache uses `ConcurrentHashMap.computeIfAbsent(key, k -> loadFromRemote(k))`. The remote call can take 3 s. During an incident, unrelated keys stalled too, some threads threw `IllegalStateException: Recursive update`, and on JDK 21 with virtual threads the whole service stopped.

**Ask.** Explain all three symptoms and redesign the loading path.

**Follow-ups**
1. What does `computeIfAbsent` lock, and for how long?
2. How does the recursive update arise?
3. Why was the effect worse with virtual threads on JDK 21?
4. Design a loader that prevents stampedes without holding a map lock during I/O.
5. What should happen to waiters when the load fails or times out?

**Senior answer:** moves the remote call out of the mapping function or uses a caching library.
**Staff answer:** explains bin-level locking and hash collisions between unrelated keys, the future-per-key pattern, failure and timeout semantics for waiters, and negative caching.

### J27 — The read-write lock that made reads slower

**Scenario.** A routing table is read 2 million times per second across 48 threads and updated about once a minute. It is guarded by a `ReentrantReadWriteLock`. Profiling shows 40% of CPU in lock acquisition on the *read* path, and writers sometimes wait seconds.

**Ask.** Why does a read lock scale badly, and what are better designs for read-mostly data?

**Follow-ups**
1. What shared state does acquiring a read lock modify?
2. Compare `StampedLock` optimistic reads, copy-on-write with a `volatile` reference, and RCU-style snapshots.
3. What consistency do readers get with an immutable snapshot swap?
4. How do writer starvation and fairness settings play into this?
5. What are the hazards of `StampedLock`?

**Senior answer:** switches to `StampedLock` or copy-on-write.
**Staff answer:** identifies cache-line contention on the lock state, picks immutable snapshot publication for this ratio, states the consistency model, and covers the pitfalls (non-reentrancy, validation discipline, memory churn on large tables).

### J28 — Single writer or lock-free: design a sequencer

**Scenario.** You must design the in-memory core of a matching engine: 500,000 orders per second, strict per-instrument ordering, p99 under 1 ms, and deterministic replay from a journal. A proposal uses a `ConcurrentSkipListMap` with many writer threads; another uses one thread per shard fed by ring buffers.

**Ask.** Choose and defend an architecture.

**Follow-ups**
1. What is the single-writer principle and what does it remove?
2. How do you get parallelism without shared mutable state?
3. Where do journaling and replication sit so they do not block the hot path?
4. How do GC and allocation affect the latency target?
5. When does lock-free shared state actually beat a single writer?

**Senior answer:** picks the ring-buffer design for lower contention.
**Staff answer:** argues from determinism, mechanical sympathy and failure recovery; partitions by instrument; treats backpressure, journaling, and GC-free hot paths as first-class.

---

## Executors, CompletableFuture and liveness failures

### J29 — A pool that deadlocks without any locks

**Scenario.** A report service uses one fixed pool of 16 threads. Each report task submits four sub-queries to the same pool and calls `future.get()`. At 16 concurrent reports the service hangs forever. The thread dump shows 16 threads in `FutureTask.get` and no deadlock reported.

**Ask.** Explain it, and give the rule that prevents this class of failure.

**Follow-ups**
1. Why does the JVM not report a deadlock?
2. Compare fixes: bigger pool, separate pools, `ForkJoinPool`, non-blocking composition.
3. How does `ForkJoinPool` compensate for blocked workers, and where does that stop?
4. How would you detect this in production automatically?
5. Does moving to virtual threads remove the problem?

**Senior answer:** separates parent and child pools.
**Staff answer:** names thread-starvation deadlock, states the invariant (never block on work queued to your own bounded pool), compares structural fixes, and adds detection.

### J30 — One blocking call in the common pool

**Scenario.** A service on 2-CPU pods uses `parallelStream()` for a batch lookup and `CompletableFuture.supplyAsync(...)` with no executor for remote calls. One slow dependency (10 s responses) caused every asynchronous operation in the service — including unrelated cache refreshes — to stall.

**Ask.** What is shared here, how big is it, and how do you restructure it?

**Follow-ups**
1. What is the common pool's parallelism on a 2-CPU container?
2. Which APIs silently use the common pool?
3. Which thread runs a `thenApply` continuation, and why does that matter?
4. What executor design would you standardise for blocking I/O vs CPU work?
5. How do you enforce "no blocking on the common pool" across teams?

**Senior answer:** passes a dedicated executor to async calls.
**Staff answer:** explains the shared pool sizing and continuation-thread semantics, defines an executor taxonomy with bounded queues and timeouts, and enforces it with tooling (blocking detectors, lint rules).

### J31 — The thread pool that never grows

**Scenario.** A `ThreadPoolExecutor` is configured with core 10, max 200 and a `LinkedBlockingQueue`. Under load only 10 threads ever run, latency climbs to minutes, and eventually the pod dies with `OutOfMemoryError`. A colleague changes the rejection policy to `CallerRunsPolicy` and now the Netty event loop freezes instead.

**Ask.** Explain the executor's growth rules and design the queueing and rejection behaviour you actually want.

**Follow-ups**
1. In what order does the executor use core threads, the queue and extra threads?
2. How do you choose queue capacity from a latency target?
3. What does each rejection policy mean as a backpressure signal?
4. Why is caller-runs dangerous on an event loop, and where is it useful?
5. How do you expose pool saturation so it is alerted on before users notice?

**Senior answer:** uses a bounded queue and a sensible rejection handler.
**Staff answer:** derives queue bound from deadline ÷ service time, treats rejection as load shedding propagated to the caller (429/503), and instruments queue time, not just size.

### J32 — Transfers that deadlock, then livelock

**Scenario.** An in-memory ledger locks two account objects per transfer. It deadlocked in production (A→B and B→A at once). The fix used `tryLock` with immediate retry; now under contention CPU hits 100% and throughput drops to near zero.

**Ask.** Fix it properly, and explain both failures.

**Follow-ups**
1. What are the necessary conditions for deadlock, and which is cheapest to break here?
2. How do you define a total lock order for objects with no natural ordering?
3. What makes `tryLock` retry loops livelock, and how do backoff and jitter help?
4. The same logic exists across two database rows. What changes?
5. How do you detect deadlock and livelock in production?

**Senior answer:** orders locks by account ID.
**Staff answer:** reasons from the Coffman conditions, handles tie-breaking, explains livelock dynamics, extends the argument to database row locks and distributed locks, and considers removing the two-lock design (single-writer per shard).

### J33 — Scheduled jobs that silently stop

**Scenario.** A cache refresher uses `scheduleAtFixedRate` on a single-thread `ScheduledExecutorService`. One day it stopped; nothing was logged; stale data was served for 14 hours. Separately, another job on the same scheduler takes 90 s and delays a heartbeat scheduled every 5 s, causing a false leader failover.

**Ask.** Explain both incidents and define a standard for scheduled work.

**Follow-ups**
1. What happens to a periodic task when one run throws?
2. Fixed rate vs fixed delay: what happens when runs overrun?
3. How should heartbeats and long jobs be isolated?
4. How do clock adjustments affect scheduling?
5. In a 12-pod deployment, how do you make a job run once, and how do you know it ran?

**Senior answer:** wraps tasks in try/catch and uses separate schedulers.
**Staff answer:** covers exception suppression, overrun semantics, isolation of liveness-critical timers, monotonic time, distributed single-execution, and staleness alerts that detect absence of success.

### J34 — Deploys drop in-flight work

**Scenario.** Every rolling deploy loses about 0.3% of in-flight orders and duplicates a few Kafka messages. The pod receives SIGTERM, has a 30 s grace period, and the code calls `executor.shutdownNow()` in a shutdown hook. Several tasks `catch (InterruptedException e) {}` and continue.

**Ask.** Design a correct shutdown sequence for this JVM.

**Follow-ups**
1. `shutdown()` vs `shutdownNow()` vs `close()`: what does each do to queued and running tasks?
2. What is the correct way to handle `InterruptedException`?
3. In what order do you stop accepting traffic, drain executors, commit offsets and close pools?
4. How does this line up with Kubernetes endpoint removal and `preStop`?
5. What do you do with work that cannot finish within the grace period?

**Senior answer:** uses graceful shutdown with `awaitTermination`.
**Staff answer:** sequences shutdown across the load balancer, server, executors, consumers and connection pools; makes work resumable or idempotent; and verifies with deploy-under-load tests.

---

## JVM internals and tooling

### J35 — Every deploy has a five-minute latency cliff

**Scenario.** After each rollout, new pods serve p99 of 2 s for the first minutes, then settle at 80 ms. With 200 pods rolling 25% at a time, the error budget burns on every deploy. Autoscaling makes it worse: new pods arrive during peaks and are immediately slow. JDK 25, Spring Boot 3.5.

**Ask.** Explain where the warm-up time goes and give options from cheap to radical.

**Follow-ups**
1. What do the interpreter, C1 and C2 each contribute, and what triggers deoptimisation?
2. What do CDS and the AOT cache in recent JDKs give you, and what do they not?
3. How would you warm an instance before it receives traffic, and what are the pitfalls of synthetic warm-up?
4. How can the load balancer help?
5. When would you consider native image or checkpoint/restore, and what do you give up?

**Senior answer:** adds warm-up requests and a readiness delay.
**Staff answer:** breaks warm-up into class loading, JIT tiers, pool and cache fill; combines AOT cache, slow-start load balancing and representative warm-up; and weighs native image/CRaC against peak throughput and operability.

### J36 — Metaspace grows until the pod dies

**Scenario.** A rules engine compiles customer-defined Groovy expressions at runtime. `OutOfMemoryError: Metaspace` occurs every two to three days with `MaxMetaspaceSize=512m`. Loaded class count grows by 40,000 per day and never drops. A second service on an application server leaks a class loader on each hot redeploy.

**Ask.** Explain when classes can be unloaded and find what is holding them.

**Follow-ups**
1. What must be true for a class and its loader to be collected?
2. Which typical references pin a class loader?
3. How do you find the retaining path in practice?
4. How should runtime-generated code be cached and bounded?
5. Is raising `MaxMetaspaceSize` ever the right answer?

**Senior answer:** caches compiled scripts and bounds the cache.
**Staff answer:** explains loader-granularity unloading, common pinning paths (thread-locals, static caches, JDBC drivers, shutdown hooks), diagnoses with class-loader statistics, and designs bounded generation with loader-per-tenant eviction.

### J37 — "CodeCache is full. Compiler has been disabled."

**Scenario.** Three weeks after start, a large monolith's throughput drops by 5× and CPU doubles. The log has one line: `CodeCache is full. Compiler has been disabled.` The application loads 180,000 classes and generates many lambda forms and proxies. A restart fixes it for another three weeks.

**Ask.** Explain the performance drop and how to prevent it.

**Follow-ups**
1. What is stored in the code cache and how is it segmented?
2. What does the JVM do when it fills, and why might compilation not resume?
3. How do you size and monitor it?
4. What application patterns bloat it?
5. How would you have caught this before production?

**Senior answer:** increases `ReservedCodeCacheSize`.
**Staff answer:** explains fallback to the interpreter, sweeper behaviour, segment sizing, monitoring via JMX/JFR with alerts, and addresses the code-generation pattern that fills it.

### J38 — `OutOfMemoryError: Direct buffer memory` at peak

**Scenario.** A Netty-based gateway with a 2 GB heap fails at peak with `OutOfMemoryError: Direct buffer memory`. Heap usage is low and GC runs rarely. Netty's leak detector, enabled in staging, prints `LEAK: ByteBuf.release() was not called`. Slow clients are common.

**Ask.** Explain how direct memory is limited and reclaimed, and find and fix the problem.

**Follow-ups**
1. What sets the direct memory limit, and how does Netty's pooled allocator account for it?
2. Why can a quiet heap make direct-memory exhaustion more likely?
3. How does reference counting work, and what are the usual leak patterns?
4. How do slow consumers turn into memory growth, and what is the backpressure mechanism?
5. Which metrics and alerts would you add?

**Senior answer:** finds the missing `release()` and raises the limit.
**Staff answer:** separates a leak from unbounded buffering, uses write-buffer watermarks and channel writability for backpressure, sizes direct memory within the container budget, and adds leak detection sampling in production.

### J39 — Find a 25% CPU regression in production

**Scenario.** After a release with 140 commits and a dependency bump, CPU per request rose 25% across the fleet. Benchmarks in CI did not catch it. You cannot restart with new flags on more than a few pods, and attaching a traditional sampling profiler showed most time in a method that turns out not to be hot.

**Ask.** Describe how you would locate the regression with production-safe tooling.

**Follow-ups**
1. Why can safepoint-biased profilers point at the wrong method?
2. JFR vs async-profiler: what does each see and cost?
3. How do you compare before and after, and what is a differential flame graph?
4. CPU time vs wall-clock vs allocation profiles: which answers which question?
5. How do you prevent the next regression from reaching production?

**Senior answer:** captures a flame graph and compares releases.
**Staff answer:** uses unbiased sampling, canary comparison on identical traffic, allocation and lock profiles, and builds continuous profiling plus a performance gate into delivery.

### J40 — Moving 300 services from JDK 17 to 25

**Scenario.** You own the programme to upgrade 300 services, 40 shared libraries and the build platform from JDK 17 to 25 within two quarters. Known hazards: libraries using `sun.misc.Unsafe` and deep reflection, Java agents attached at runtime, bytecode tools pinned to old class-file versions, removed or disabled legacy features, and GC default changes.

**Ask.** Present the plan, the risks and the way you would know it is going wrong.

**Follow-ups**
1. Which categories of breakage do you expect, and how do you find them before runtime?
2. In what order do libraries, build tooling and services move?
3. How do you separate "compile on 25" from "run on 25", and why does that matter?
4. Which runtime behaviours changed that tests will not catch?
5. How do you handle the 10% of services with no active owner?

**Senior answer:** upgrades dependencies, fixes illegal reflective access, runs tests.
**Staff answer:** runs it as a programme: inventory and static scanning, toolchain-first ordering, run-before-compile strategy, canary with performance baselines, clear ownership and deadlines, and a paved path that keeps future upgrades cheap.
