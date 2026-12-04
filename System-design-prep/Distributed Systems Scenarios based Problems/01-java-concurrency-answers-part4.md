# 01 — Answers, Part 4: Modern Java & Concurrency (J31–J40)

Staff-level reference answers for `01-java-concurrency-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## J31 — The thread pool that never grows

### The 60-second answer

A `ThreadPoolExecutor` (TPE) only creates threads beyond `corePoolSize` when the work queue *refuses* a task. An unbounded `LinkedBlockingQueue` never refuses, so `maximumPoolSize=200` is dead configuration: the pool is "10 threads plus an infinite queue". Once arrivals exceed what 10 threads can serve, the queue grows without limit, latency becomes queue length divided by service rate (minutes), and the queued tasks, each holding its request, eventually exhaust the heap. `CallerRunsPolicy` did not add capacity; it moved the overflow onto the submitting thread, which here is a Netty event loop, so one blocking task froze every connection multiplexed on that loop. What I want instead: a pool sized from downstream capacity, a queue bounded by the latency budget (deadline ÷ service time, not "1000 because it is round"), rejection that surfaces to the caller as explicit load shedding (HTTP 503/429 with `Retry-After`), and an alert on *time spent in the queue*, not on queue length.

### Mechanism from first principles

`ThreadPoolExecutor.execute(task)` is three checks in a fixed order:

```
execute(task)
   |
   |  workerCount < corePoolSize ?
   +--- yes --> start a NEW thread with this task        (even if other core threads are idle)
   |
   |  workQueue.offer(task) succeeds ?
   +--- yes --> task is queued; an existing thread will take() it later
   |
   |  workerCount < maximumPoolSize ?
   +--- yes --> start a NEW (non-core) thread with this task
   |
   +--- no  --> RejectedExecutionHandler.rejectedExecution(task, executor)
```

The executor never looks at queue *length* or thread *idleness* to decide to grow. The only growth trigger past core is `offer()` returning `false`. Three queue types therefore give three different executors from the same constructor:

| Queue | `offer()` fails when | Resulting behaviour |
|---|---|---|
| `LinkedBlockingQueue` (no capacity) | never | core threads only; max ignored; unbounded memory |
| `ArrayBlockingQueue(n)` / `LinkedBlockingQueue(n)` | n tasks are waiting | core threads, then queue fills to n, *then* threads grow to max, then reject |
| `SynchronousQueue` | no thread is currently waiting in `take()` | direct hand-off: grows to max immediately, then rejects; no queueing at all |

Note the unintuitive middle row: with a bounded queue the extra threads appear only *after* the queue is full, which is the moment latency is already at its worst. Most services want the opposite order (add threads first, queue second), which is why the practical answer is usually "core = max".

The arithmetic for this incident. The scenario gives the pool shape, not the workload, so assume a 200 ms task (a blocking database or HTTP call) and 80 submissions per second:

```
capacity         = threads / service time = 10 / 0.2 s  = 50 tasks/s
arrival rate     = 80 tasks/s
backlog growth   = 80 - 50                               = 30 tasks/s

after 10 minutes : 30 * 600                              = 18,000 queued tasks
wait for the last task = 18,000 / 50                     = 360 s  (six minutes)
heap held        = 18,000 * ~50 KB (request + closure)   = ~900 MB
```

Three things follow. First, any utilisation above 100% produces unbounded delay, not "a bit slower"; the queue is an integrator of the overload. Second, the callers gave up after their own timeout (say 2 s), so after the first few seconds *every* task the pool executes is for a client that has gone: throughput is 50/s and goodput is zero. Third, the queue nodes pin request bodies, so the `OutOfMemoryError` is a consequence of the latency failure, not a separate bug.

Why `CallerRunsPolicy` froze Netty. That policy runs the rejected task synchronously in the thread that called `execute()`. The intent is backpressure: the producer is busy, so it stops producing. That is sound when the producer is a dedicated thread. A Netty event loop is not a producer of one stream of work; it is the single thread that performs all reads, writes and timers for hundreds or thousands of channels. A 200 ms blocking call on it stalls every one of those channels, including health checks and the responses of requests that were already finished. With a default of 2 × cores event loops, a handful of rejections is enough to stop the server. (For the change to have had any effect, the queue must have been bounded at the same time; with an unbounded queue no policy ever fires.)

### Diagnosis

In order, cheapest first:

1. **Confirm the pool shape from a thread dump.** `jcmd <pid> Thread.print | grep -c '"orders-worker-'` returns 10 and never more. All ten are `RUNNABLE` in a socket read or `TIMED_WAITING` in a driver, none are parked in `LinkedBlockingQueue.take` (which is what idle workers look like).
2. **Measure the queue.** If the executor is reachable: `executor.getQueue().size()`, `getActiveCount()`, `getLargestPoolSize()`. `getLargestPoolSize() == corePoolSize` after a load peak is the signature of an unreachable maximum.
3. **Confirm what the heap holds.** `jcmd <pid> GC.class_histogram | head -30` shows `java.util.concurrent.LinkedBlockingQueue$Node` and the task class (or `FutureTask`, `CompletableFuture$AsyncSupply`) with the same instance count, in the tens of thousands, plus the request DTOs they retain.
4. **Read the configuration.** Search for `new LinkedBlockingQueue<>()` with no argument, `Executors.newFixedThreadPool` (same unbounded queue), and Spring's `ThreadPoolTaskExecutor` without `setQueueCapacity` (its default capacity is `Integer.MAX_VALUE`).
5. **For the Netty freeze**, the thread dump is conclusive: an event-loop thread whose stack contains the rejection handler and then business code.

```
"nioEventLoopGroup-3-2" #41 daemon prio=10 cpu=812.44ms elapsed=3605.12s
   java.lang.Thread.State: RUNNABLE
        at sun.nio.ch.SocketDispatcher.read0(Native Method)
        ...
        at com.acme.orders.PricingClient.quote(PricingClient.java:88)
        at java.util.concurrent.ThreadPoolExecutor$CallerRunsPolicy.rejectedExecution(ThreadPoolExecutor.java:2030)
        at java.util.concurrent.ThreadPoolExecutor.reject(ThreadPoolExecutor.java:833)
        at java.util.concurrent.ThreadPoolExecutor.execute(ThreadPoolExecutor.java:1365)
        at com.acme.gateway.OrderHandler.channelRead0(OrderHandler.java:57)
        at io.netty.channel.SimpleChannelInboundHandler.channelRead(SimpleChannelInboundHandler.java:99)
```

Line numbers vary by JDK build; the shape (event loop → `execute` → `CallerRunsPolicy` → blocking I/O) is what matters.

### Fix

**Immediate mitigation.** Remove `CallerRunsPolicy` from anything fed by an event loop, bound the queue, and fail fast. Even a crude bound (queue of 100, `AbortPolicy`, map the exception to 503) converts a total outage into partial shedding within one deploy.

**Durable design.** Size threads from the downstream, bound the queue from the deadline, make rejection explicit, and drop work whose deadline passed while it queued.

```
threads   = min( arrival rate * service time / target utilisation , downstream concurrency limit )
          = min( 80/s * 0.2 s / 0.7 , 40 connections )  = min(23, 40)  -> 24

queue     = queue-wait budget * pool throughput
          = 0.25 s * (24 / 0.2 s)  = 0.25 * 120  = 30
```

```java
public final class BoundedExecutors {

    /** Fixed-size pool, bounded queue, reject by exception. Threads are added before queueing because core == max. */
    public static ThreadPoolExecutor blockingIo(String name, int threads, int queueCapacity) {
        ThreadFactory tf = Thread.ofPlatform().name(name + "-", 0).daemon(false).factory();
        ThreadPoolExecutor tpe = new ThreadPoolExecutor(
                threads, threads,                         // core == max: every thread is used before any queueing
                60, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),  // bound derived from the latency budget
                tf,
                new ThreadPoolExecutor.AbortPolicy());    // RejectedExecutionException: the caller decides
        tpe.allowCoreThreadTimeOut(true);                 // idle threads retire, so "core == max" costs nothing when quiet
        return tpe;
    }
}
```

The submitting side on an event loop never blocks and never runs the task itself:

```java
@Override
protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
    long enqueuedAt = System.nanoTime();
    long deadlineAt = enqueuedAt + TimeUnit.MILLISECONDS.toNanos(800);
    req.retain();                                           // ownership moves to the task
    try {
        pool.execute(() -> {
            try {
                long waited = System.nanoTime() - enqueuedAt;
                queueWait.record(waited, TimeUnit.NANOSECONDS);
                if (System.nanoTime() - deadlineAt > 0) {   // expired while queued: do not do dead work
                    expired.increment();
                    writeStatus(ctx, HttpResponseStatus.SERVICE_UNAVAILABLE, "1");
                    return;
                }
                FullHttpResponse resp = handle(req, deadlineAt);   // blocking work, off the event loop
                ctx.writeAndFlush(resp);                           // safe from any thread; Netty hops to the loop
            } finally {
                req.release();
            }
        });
    } catch (RejectedExecutionException e) {
        req.release();                                      // the task will never run
        rejected.increment();
        writeStatus(ctx, HttpResponseStatus.SERVICE_UNAVAILABLE, "1");   // Retry-After: 1
    }
}
```

On a virtual-thread stack the same policy is expressed without a pool: one virtual thread per task, a `Semaphore` with `tryAcquire(queueWaitBudget)` per downstream. The reasoning is in J02 and J07; the numbers (limit, wait budget) are derived the same way.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| core = max, bounded `ArrayBlockingQueue`, `AbortPolicy` | Predictable capacity, bounded latency and memory, explicit shedding | Rejections under burst; needs a sized bound | Default for blocking I/O behind a request path |
| `SynchronousQueue`, core 0, max N | No queueing delay at all; latency is service time or rejection | No burst absorption; every burst above N sheds | Latency-critical paths where waiting is worse than failing |
| core < max with bounded queue (the JDK's native order) | Few threads in the steady state | Threads appear only after the queue is full, i.e. after latency is already bad | Rarely; only if thread count is the scarce resource |
| Unbounded queue | Never rejects | Unbounded latency and memory; hides overload until the process dies | Never on a request path; acceptable for a tiny, self-limited internal producer |
| `CallerRunsPolicy` | Automatic producer slow-down, no lost work | Blocks the producer; fatal on event loops and shared pools | Dedicated producer threads: batch readers, a single ingest loop |
| Queue with dequeue-time deadline check (shown above) | No work for callers who already gave up | Slightly more code; needs a propagated deadline | Always, once deadlines exist (see J13) |

### How the fix itself can fail

- **Rejections trigger retry storms.** A 503 that clients retry immediately multiplies the arrival rate. Guardrails: `Retry-After`, client retry budgets (for example at most 10% extra load), jittered backoff, and no retries at more than one layer.
- **The bound is right today and wrong after the downstream slows.** If service time goes from 200 ms to 2 s, a queue of 30 now represents 30 × 2 s / 24 threads = 2.5 s of waiting. The dequeue-time deadline check is what keeps the design correct when the static number is stale. A further step is last-in-first-out service or a CoDel-style drop under sustained overload, so fresh requests are served and stale ones dropped.
- **Too many threads move the collapse downstream.** Raising the pool to 200 against a database pool of 40 just queues on the connection pool instead (J02). The pool size is capped by the smallest downstream limit.
- **Lost tasks.** With `submit()`, a task discarded by `DiscardPolicy` or `DiscardOldestPolicy` leaves a `Future` that never completes; a caller in `get()` without a timeout hangs forever. Use `AbortPolicy` unless the work is genuinely droppable, and always `get` with a timeout.
- **Reference-counted or transactional inputs.** If rejection is not handled, resources handed to the task leak (the `req.release()` in the `catch` above is not optional).
- **`allowCoreThreadTimeOut` with thread-locals.** Threads that retire lose warmed thread-local caches; harmless, but it shows up as allocation after quiet periods.

### Follow-ups

**1.** Below `corePoolSize`, every `execute` starts a new thread, even when existing core threads are idle; this is why a pool "warms" to core size and stays there (`prestartAllCoreThreads()` does it eagerly). At or above core size, the task is offered to the queue. Only if the offer fails does the executor try to start a non-core thread, up to `maximumPoolSize`. Only if that also fails does it call the rejection handler. Idle non-core threads die after `keepAliveTime`; core threads live for ever unless `allowCoreThreadTimeOut(true)`. So the order is core threads → queue → extra threads → reject, and with an unbounded queue steps three and four are unreachable. `Executors.newFixedThreadPool` and `newSingleThreadExecutor` are this configuration; `newCachedThreadPool` is the opposite extreme (`SynchronousQueue`, max `Integer.MAX_VALUE`), which trades unbounded queue for unbounded threads.

**2.** Start from the caller's deadline, not from memory. Decompose: deadline = queue wait + service time + margin for network and serialisation. With an 800 ms deadline, a 200 ms p50 and 450 ms p99 service time and 100 ms margin, the queue-wait budget is 800 − 450 − 100 = 250 ms. A task entering a queue of length Q waits about Q ÷ throughput, where throughput = threads ÷ mean service time = 24 ÷ 0.2 = 120/s. So Q = 0.25 × 120 = 30. Anything deeper is work that will finish after the caller has given up. Then sanity-check burst absorption: a queue of 30 absorbs a burst of 30 above capacity, for example 150/s for one second against 120/s capacity. If bursts are larger, the answer is more capacity or shedding, not a deeper queue: a deeper queue converts a burst into a latency violation for everyone behind it.

**3.** `AbortPolicy` throws `RejectedExecutionException`: an explicit, synchronous "no" that the submitter can translate into 503/429, a fallback or a retry elsewhere. It is the only policy that makes overload visible to the caller. `CallerRunsPolicy` is implicit backpressure: the submitter pays for the task with its own time, so its production rate falls to the pool's rate plus one thread; nothing is lost and nothing is signalled. `DiscardPolicy` silently drops the new task: an explicit decision that this work has no value under overload (metrics samples, cache refresh hints), and a bug everywhere else. `DiscardOldestPolicy` drops the head of the queue and retries the submit: "latest wins", right for state updates where a newer value supersedes an older one, wrong for anything with a waiting caller, and unsafe with a priority queue (it discards the highest-priority item). A custom handler that blocks on `queue.put()` is a fifth option: it turns the pool into a blocking bounded buffer, which is correct backpressure for a dedicated producer thread and has exactly the caller-runs hazard on a shared one.

**4.** An event loop is a shared, single thread whose contract is "never block": one loop serves many channels, so a blocked loop means stalled reads, unflushed writes, missed idle timeouts and failed health checks for all of them, and the stall is invisible to pool metrics because the work is not on the pool. The same applies to any shared submitter: the `ForkJoinPool` common pool (J30), a Kafka poll thread that must call `poll()` within `max.poll.interval.ms`, a scheduler thread (J33). Caller-runs is useful where the submitter is dedicated and slowing it is the goal: a batch job reading a file and fanning out rows, an ETL (extract-transform-load) stage, a single ingest thread reading from a socket where TCP flow control then pushes back on the sender. The test is: "if this thread stops for one task's duration, who else stops?" If the answer is "only the producer of this work", caller-runs is fine.

**5.** Instrument four things and alert on the first two. (a) **Queue wait time** as a histogram: record `now − enqueueTime` when the task starts. This is the user-facing signal; queue *size* means nothing without service time. (b) **Rejections and expired-in-queue** as counters: any sustained non-zero rate is shedding. (c) **Utilisation**: active threads ÷ pool size, as a time-weighted average. (d) Queue depth ÷ capacity. Micrometer's `ExecutorServiceMetrics.monitor(registry, executor, "orders")` wraps the executor and publishes `executor.active`, `executor.queued`, `executor.queue.remaining`, `executor.pool.size`, the `executor` timer (run time) and the `executor.idle` timer (time between submission and start, i.e. queue wait); verify metric names against your Micrometer version. Alert thresholds tied to the budget: page when p99 queue wait exceeds half the budget (125 ms) for five minutes, or utilisation is above 80% for ten minutes; ticket on any rejection. The first alert fires while users are still inside their deadline, which is the point.

### What a weak answer misses

- That `maximumPoolSize` is unreachable with an unbounded queue, and that with a bounded queue threads grow only *after* the queue is full.
- That queue capacity is a latency decision (deadline ÷ service time), and that a queued task for a caller who has timed out is pure waste.
- That `CallerRunsPolicy` is backpressure on the *submitting thread*, so its safety depends entirely on who submits.
- That discarded `FutureTask`s never complete, so waiters hang.
- Measuring queue time rather than queue length.

Related: J02 (the pool as an implicit admission controller), J07 (limits without pools on virtual threads), J29 (starvation deadlock in a bounded pool), J30 (common pool and continuation threads), J13 (deadline propagation), J34 (draining this pool on shutdown).

---

## J32 — Transfers that deadlock, then livelock

### The 60-second answer

The deadlock is a circular wait: transfer A→B holds A and wants B while transfer B→A holds B and wants A. The cheapest of the four deadlock conditions to break is the cycle itself: acquire the two locks in one global order (lower account ID first), and a cycle cannot form. The "fix" with `tryLock` and immediate retry broke a different condition (hold-and-wait) but did it symmetrically: two threads take their first lock, fail on the second, release, and retry in step, for ever. Nothing is blocked, so no deadlock detector fires; the CPU is spent acquiring and releasing locks and bouncing their cache lines. That is livelock. The proper fix is lock ordering with a defined tie-break, with timed `tryLock` plus jittered backoff kept only where ordering is impossible. The better question is whether two locks are needed at all: a single writer per shard of accounts, or one atomic conditional update per row in a database, removes the class of bug.

### Mechanism from first principles

Deadlock requires all four Coffman conditions simultaneously:

| Condition | In this ledger | Cost of breaking it |
|---|---|---|
| Mutual exclusion | An account lock has one holder | High: needs a lock-free or single-writer redesign |
| Hold and wait | A thread holds A while waiting for B | Medium: `tryLock` and release-all; invites livelock |
| No preemption | A lock cannot be taken away from its holder | High: needs abortable transactions |
| Circular wait | T1 waits for T2 which waits for T1 | Low: impose a total order on lock acquisition |

The original failure:

```
time   T1: transfer(A -> B)            T2: transfer(B -> A)
 t0    lock(A)  acquired
 t1                                    lock(B)  acquired
 t2    lock(B)  blocks (held by T2)
 t3                                    lock(A)  blocks (held by T1)
       -------- cycle in the wait-for graph: T1 -> T2 -> T1; both parked for ever --------
```

The window is small (between acquiring the first and second lock), which is why it survived testing and appeared in production at volume: with thousands of transfers per second between a small set of hot accounts, a window of a few hundred nanoseconds is hit daily.

The livelock after the `tryLock` change:

```
time   T1: transfer(A -> B)            T2: transfer(B -> A)
 t0    tryLock(A) ok
 t0                                    tryLock(B) ok
 t1    tryLock(B) fails
 t1                                    tryLock(A) fails
 t2    unlock(A); retry immediately
 t2                                    unlock(B); retry immediately
 t3    tryLock(A) ok                   tryLock(B) ok        <- same state as t0
       ... repeats while the two threads stay in phase ...
```

Two threads alone drift out of phase quickly. The production failure is the many-thread version. With 64 threads and a few hot accounts, each attempt has a probability p of failing because *some* other thread holds one of the two locks; each failure costs two compare-and-set (CAS) operations and two cache-line transfers of the lock state between cores, and the failed attempt itself held a lock briefly, causing *other* attempts to fail. Failures cause failures. As load rises, p approaches 1, the expected number of attempts per completed transfer (1 ÷ (1 − p)) explodes, and the system does lock traffic at 100% CPU with almost no transfers completing. The run queue is full of runnable threads, so there is no natural pause to break the pattern.

Lock ordering removes the cycle by construction. If every thread acquires the lower-ordered lock first, then a thread waiting for lock X holds only locks ordered below X; following the wait-for chain, lock order strictly increases, so the chain cannot return to its start.

### Diagnosis

**Deadlock.** A thread dump names it.

```
$ jcmd <pid> Thread.print -l
...
Found one Java-level deadlock:
=============================
"transfer-17":
  waiting for ownable synchronizer 0x00000007142a9e10, (a java.util.concurrent.locks.ReentrantLock$NonfairSync),
  which is held by "transfer-4"
"transfer-4":
  waiting for ownable synchronizer 0x00000007142a9d48, (a java.util.concurrent.locks.ReentrantLock$NonfairSync),
  which is held by "transfer-17"
```

Detection covers both monitors (`synchronized`) and ownable synchronizers (`ReentrantLock`, write locks). It does not cover semaphores, latches, or waits on futures (J29), and has gaps for virtual threads on older releases (J06). Externally the signature is: in-flight transfers flat, completions for the affected accounts zero, CPU low, the same threads `WAITING` in successive dumps.

**Livelock.** Nothing is blocked, so the dump looks healthy. Look at:

1. CPU at 100% with completed transfers per second near zero: work without progress.
2. Thread dumps taken five seconds apart: threads are `RUNNABLE` in `ReentrantLock.tryLock`, `unlock`, or the retry loop, never parked.
3. A CPU profile (J39): the flame graph is dominated by `AbstractQueuedSynchronizer.compareAndSetState`, `tryLock`, `unlock` and the loop body, not business logic.
4. If instrumented: attempts ÷ completions. Healthy is close to 1; this incident shows hundreds.
5. `perf stat -e cache-misses,context-switches -p <pid>`: high cache misses, low voluntary context switches (threads are spinning, not sleeping).

### Fix

**Immediate mitigation.** Put a bounded, randomised sleep in the retry path and cap attempts. It is three lines, it restores throughput within one deploy, and it buys time for the ordered-lock change.

**Durable fix 1: total order.** Give every account an immutable, unique, comparable identity and always lock the lower one first.

```java
public final class Account {
    private static final AtomicLong SEQ = new AtomicLong();

    private final long id;                         // business ID if unique and immutable ...
    private final long lockOrder = SEQ.incrementAndGet();   // ... otherwise an assigned, never-reused order
    private final ReentrantLock lock = new ReentrantLock();
    private long balanceMinor;

    // accessors omitted
}

public final class Ledger {

    public void transfer(Account from, Account to, long amountMinor) {
        if (amountMinor <= 0) throw new IllegalArgumentException("amount must be positive");
        if (from == to) throw new IllegalArgumentException("same account");   // would otherwise self-deadlock a non-reentrant lock

        Account first  = from.lockOrder() < to.lockOrder() ? from : to;
        Account second = first == from ? to : from;

        first.lock().lock();
        try {
            second.lock().lock();
            try {
                if (from.balanceMinor() < amountMinor) throw new InsufficientFundsException(from.id());
                from.debit(amountMinor);           // both checks and both writes inside both locks
                to.credit(amountMinor);
            } finally {
                second.lock().unlock();
            }
        } finally {
            first.lock().unlock();
        }
    }
}
```

**Durable fix 2: when order cannot be imposed** (locks owned by different libraries, lock set discovered incrementally), use timed `tryLock`, release everything on failure, back off with jitter, and bound the attempts so the caller gets an answer.

```java
boolean transferWithBackoff(Account a, Account b, long amountMinor, long deadlineNanos) throws InterruptedException {
    long backoffNanos = 50_000;                                   // 50 microseconds
    final long maxBackoffNanos = 5_000_000;                       // 5 ms
    while (System.nanoTime() - deadlineNanos < 0) {
        if (a.lock().tryLock(1, TimeUnit.MILLISECONDS)) {
            try {
                if (b.lock().tryLock(1, TimeUnit.MILLISECONDS)) {
                    try { apply(a, b, amountMinor); return true; }
                    finally { b.lock().unlock(); }
                }
            } finally {
                a.lock().unlock();
            }
        }
        retries.increment();
        // full jitter: sleep a uniformly random time in [0, backoff], then double the ceiling
        LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(backoffNanos + 1));
        if (Thread.interrupted()) throw new InterruptedException();
        backoffNanos = Math.min(backoffNanos * 2, maxBackoffNanos);
    }
    return false;                                                 // caller maps to a retryable failure
}
```

**Durable fix 3: remove the two-lock design.** Partition accounts into shards, give each shard exactly one writer thread, and route each transfer by account. A transfer inside one shard needs no locks. A cross-shard transfer becomes two ordered steps (debit on the source shard, then credit on the destination shard, with a journal entry so a crash between them is recoverable). This is the single-writer argument of J28 applied to a ledger; it trades lock complexity for a small saga.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Global lock order (by ID) | Deadlock impossible by construction; no retries; simple to review | Every code path that takes two locks must use the helper; needs a unique immutable key | Default whenever the full lock set is known up front |
| Timed `tryLock` + jittered backoff + attempt bound | Works when order cannot be imposed; caller always gets an answer | Wasted work under contention; tail latency; starvation is possible | Lock sets discovered dynamically; third-party locks |
| One coarse lock for the whole ledger | Trivially correct | Serialises all transfers; one slow holder stops everything | Low volume, or as a temporary safe state |
| Striped locks (N stripes, ordered by stripe index) | Bounded number of locks for millions of accounts | Unrelated accounts contend on a stripe; same-stripe pair must lock once | Very large key spaces with memory pressure |
| Single writer per shard | No locks, no deadlock, deterministic replay | Cross-shard transfers need a two-step protocol; throughput per shard is one core | High-volume ledgers, matching engines (J28) |
| Optimistic versioning (read, compute, CAS both, retry) | No blocking | Multi-object CAS is not atomic without extra machinery; retry storms under contention | Rarely for two-object invariants |

### How the fix itself can fail

- **Unstable ordering key.** If the order is derived from something mutable (a renumbered ID, a field that changes on merge), two threads can disagree on the order. The key must be `final` and unique.
- **A third lock outside the order.** A listener, audit logger or cache that is called while both account locks are held and takes its own lock reintroduces a cycle through a different path. Rule: no callbacks to foreign code and no I/O while holding account locks; keep the critical section to the balance arithmetic.
- **Identity-hash ties.** If `System.identityHashCode` is used as the order, two distinct objects can share a hash; without the tie-break lock below, the pair is unordered and can deadlock.
- **Backoff without a bound.** Exponential backoff with no cap produces multi-second sleeps after a short burst; no attempt limit produces invisible starvation. Cap both and count the failures.
- **Unfairness.** Non-fair `ReentrantLock` allows barging; a thread can lose repeatedly. Fair mode fixes that at a large throughput cost; usually the right answer is to reduce hold time, not to switch fairness.
- **Single-writer shard hot spots.** One very active account pins its whole shard to one core; shard by account, monitor per-shard queue depth, and be able to re-shard.

### Follow-ups

**1.** Mutual exclusion, hold-and-wait, no preemption, circular wait; all four must hold. Mutual exclusion is intrinsic to a balance update done with locks. Preemption would require aborting a transfer mid-flight and undoing it, which is a transaction system. Hold-and-wait can be broken with all-or-nothing acquisition (`tryLock` both or release both), which is what the second attempt did, at the price of retries and livelock. Circular wait is broken by an ordering rule that costs one comparison per transfer and no retries. Cheapest in code, in CPU and in review effort is the order, which is why it is the standard answer.

**2.** Prefer an identity you assign: a `final long` from an `AtomicLong` at construction, or the immutable primary key. If neither exists and you cannot add a field, `System.identityHashCode(obj)` gives an order that is stable for the object's lifetime but not unique. For the rare equal-hash pair, acquire a single global "tie" lock first, then the two locks in any order: because every tied pair goes through the one tie lock, at most one thread at a time is inside the unordered region, so no cycle can form. This is the pattern from *Java Concurrency in Practice*. Also decide the degenerate case explicitly: a transfer from an account to itself should be rejected (or lock once), and with striped locks two accounts on the same stripe must take that stripe once.

**3.** Livelock needs symmetry and immediacy: threads run the same deterministic protocol, conflict, undo, and retry at the same instant, so they conflict again. Every failed attempt still acquires a lock for a moment, so it also inflicts failure on others; the system has positive feedback. Backoff reduces the attempt rate so the lock is free a larger fraction of the time; jitter (a random delay) breaks the symmetry so two contenders do not come back together. "Full jitter" (uniform in 0..ceiling, ceiling doubling to a cap) spreads retries better than a fixed delay plus small noise. It is the same reasoning as Ethernet collision backoff and client retry storms. Two more requirements make it production-grade: a deadline or attempt bound so the caller is told "busy, retry later", and a metric for retries per success so the condition is visible before it is total.

**4.** With two database rows the locks are row locks taken by `UPDATE` or `SELECT ... FOR UPDATE`, and three things change. First, the database detects deadlocks itself: it finds the cycle in its wait-for graph and aborts one transaction (PostgreSQL after `deadlock_timeout`, default 1 s, with SQLSTATE `40P01`; MySQL/InnoDB with error 1213). So the failure mode is an error to retry, not a hang, and the application must retry the whole transaction with backoff and be idempotent. Second, ordering still prevents it: lock both rows in key order in one statement, `SELECT id, balance FROM account WHERE id IN (:a, :b) ORDER BY id FOR UPDATE`, then update. Third, you can often avoid holding two locks across application round-trips at all: a conditional debit `UPDATE account SET balance = balance - :amt WHERE id = :from AND balance >= :amt` followed by the credit, in one transaction, in key order. Across *two databases or services* there is no shared lock manager and no global deadlock detector: use a saga or reserve/confirm protocol with timeouts, and if a distributed lock is unavoidable it needs a lease and a fencing token, because a paused holder can outlive its lease.

**5.** Deadlock: run `ThreadMXBean.findDeadlockedThreads()` on a timer (every 30–60 s; it is cheap for hundreds of threads), export a gauge, and on detection log the full thread info and alert. Complement it with a progress metric per critical operation, because the detector does not see non-lock waits. Livelock has no detector; it is defined by the absence of progress, so alert on that: CPU above 80% while completions per second are below, say, 20% of the level that CPU normally buys; attempts-per-success above a small threshold; lock-acquire latency histograms. A continuous profiler makes the post-mortem trivial. For both, a "transfer in flight for more than N seconds" watchdog that dumps threads once is worth more than any after-the-fact log search.

```java
@Scheduled(fixedDelay = 30_000)
void checkDeadlocks() {
    ThreadMXBean mx = ManagementFactory.getThreadMXBean();
    long[] ids = mx.findDeadlockedThreads();              // monitors and ownable synchronizers
    deadlockedGauge.set(ids == null ? 0 : ids.length);
    if (ids != null) {
        for (ThreadInfo ti : mx.getThreadInfo(ids, true, true)) log.error("DEADLOCK {}", ti);
    }
}
```

### What a weak answer misses

- Naming the four conditions and saying *which* one each fix breaks, and why the `tryLock` fix traded deadlock for livelock.
- The tie-break for objects without a natural order, and the self-transfer and same-stripe cases.
- That livelock is invisible to deadlock detection and must be found by a progress metric or a profile.
- That databases detect and abort deadlocks, so the application contract becomes "retry the transaction idempotently".
- Questioning the two-lock design itself (single writer per shard, conditional updates).

Related: J28 (single-writer design), J29 (deadlock without locks), J06 (detection limits with virtual threads), J22 (lock-free alternatives and their hazards), J27 (lock contention on the read path), J39 (profiling the spin).

---

## J33 — Scheduled jobs that silently stop

### The 60-second answer

Two documented behaviours of `ScheduledThreadPoolExecutor` (STPE) caused two incidents. First: when one run of a periodic task throws, the executor stores the exception in the task's `ScheduledFuture` and never schedules the task again. Nobody calls `get()` on that future, the worker thread survives, and nothing is logged, so the refresher simply stopped and the cache served 14-hour-old data. Second: a single-thread scheduler runs one task at a time, so a 90 s job delays everything else on it; the 5 s heartbeat missed about 18 beats, the lease expired, and the cluster failed over from a healthy leader. The standard I would set: every periodic task is wrapped so that it cannot throw and always records an outcome; liveness-critical timers have their own thread and do nothing but the beat; scheduler threads trigger work and never perform long work; overrun policy is explicit; and every job exports "time since last success", with an alert on the *absence* of success rather than the presence of an error.

### Mechanism from first principles

A periodic task inside STPE is a `ScheduledFutureTask` in a delay queue ordered by next trigger time (a `System.nanoTime()` value). Its `run()` is, in outline:

```java
// java.util.concurrent.ScheduledThreadPoolExecutor.ScheduledFutureTask (simplified)
public void run() {
    if (!canRunInCurrentRunState(this)) cancel(false);
    else if (!isPeriodic())             super.run();
    else if (super.runAndReset()) {     // returns false if the task body threw
        setNextRunTime();               // fixed rate: time += period;  fixed delay: time = now + delay
        reExecutePeriodic(outerTask);   // put it back in the queue
    }
}
```

`FutureTask.runAndReset()` catches `Throwable`, records it as the future's outcome and returns `false`. Because the exception is caught, the thread's `UncaughtExceptionHandler` is never called and the worker does not die; because re-queueing is inside the `if`, the task is gone. The Javadoc states it: if any execution of the task encounters an exception, subsequent executions are suppressed.

```
refresh every 60 s on a single scheduler thread

t=0     run ok          -> requeued for t=60
t=60    run ok          -> requeued for t=120
t=120   run throws      -> exception stored in the ScheduledFuture; NOT requeued
t=180   (nothing)       thread idle and healthy, queue empty, no log line
 ...
t=14 h  someone notices prices are stale
```

The second incident is queueing on one thread:

```
single scheduler thread;  heartbeat period 5 s;  lease time-to-live 15 s

t=0    heartbeat (5 ms)
t=1    report job starts ......................................... runs 90 s
t=5    heartbeat due   -> waits in the delay queue (no free thread)
t=10   heartbeat due   -> still the same queued task; fixed-rate runs never overlap
t=16   lease expires on the coordinator -> another node becomes leader      <- false failover
t=91   report job ends
t=91   heartbeat runs, and with scheduleAtFixedRate runs again ~17 more times
       back-to-back to "catch up" the missed periods (t=10, 15, ... 90)
```

Missed beats: the triggers at t=5 through t=90 are 18 scheduled executions that could not start on time. The catch-up burst is the fixed-rate contract: the next trigger time is the previous *scheduled* time plus the period, so after an overrun the triggers are in the past and fire immediately, one after another, until the schedule has caught up. With fixed delay the next trigger is the *completion* time plus the delay, so there is no burst, but the period stretches by the task's run time.

Two further facts about the class matter for the standard. STPE uses an unbounded delay queue, so, by the same rule as J31, its `maximumPoolSize` is irrelevant: it is a fixed pool of `corePoolSize` threads. And it measures time with `System.nanoTime()`, a monotonic clock, not the wall clock.

### Diagnosis

**The silent stop.**

1. The data is the first witness: a "last refreshed" timestamp or gauge that stopped advancing at a precise instant.
2. Find the exception that nobody read. If the code kept the `ScheduledFuture`: `future.isDone()` is `true` for a periodic task only if it was cancelled or it threw, and `future.get()` throws `ExecutionException` with the original cause. In a live JVM this can be read from a heap dump (`ScheduledFutureTask.outcome`) or by a debugger or diagnostic endpoint.
3. Thread dump: the scheduler thread is idle, parked in the delay queue, which rules out a hang.

```
"cache-refresh-1" #33 prio=5 os_prio=0 cpu=4211.07ms elapsed=51840.22s
   java.lang.Thread.State: WAITING (parking)
        at jdk.internal.misc.Unsafe.park(Native Method)
        at java.util.concurrent.locks.LockSupport.park(LockSupport.java:371)
        at java.util.concurrent.locks.AbstractQueuedSynchronizer$ConditionObject.await(...)
        at java.util.concurrent.ScheduledThreadPoolExecutor$DelayedWorkQueue.take(ScheduledThreadPoolExecutor.java:1177)
```

`WAITING` (not `TIMED_WAITING`) in `DelayedWorkQueue.take` means the queue is *empty*: there is no next run. A healthy periodic scheduler shows `TIMED_WAITING` in `available.awaitNanos`.

4. Logs at the stop time for the dependency the refresher calls (a timeout, a 500, a `NullPointerException` on an unexpected payload) explain the cause of the one failed run.

**The delayed heartbeat.**

1. Coordinator-side: lease renewal timestamps for the old leader show a gap of about 90 s, then a burst.
2. Thread dump during the gap: the one scheduler thread is `RUNNABLE` inside the report job.
3. Rule out the look-alikes: a stop-the-world pause or CPU throttling would stall *every* thread (J17, J20); here request threads kept serving.
4. Measure scheduling lag directly: record `actual start − intended start` per run. For the heartbeat it shows 0 ms, then 86 s.

### Fix

**Immediate mitigation.** Wrap both task bodies in `try/catch (Throwable)` with logging so a failed run is survivable, and move the heartbeat to its own single-thread scheduler. Both are small, safe changes.

**Durable fix: one scheduling standard, enforced by a wrapper.** Application code does not call `scheduleAtFixedRate` on a raw executor.

```java
public final class SafeScheduler implements AutoCloseable {

    private final ScheduledThreadPoolExecutor timer;      // triggers only; never runs long work
    private final ExecutorService workers;                // bounded pool for job bodies (see J31)
    private final MeterRegistry metrics;

    public SafeScheduler(String name, ExecutorService workers, MeterRegistry metrics) {
        this.timer = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().name(name + "-timer").daemon(true).factory());
        this.timer.setRemoveOnCancelPolicy(true);          // cancelled tasks leave the queue immediately
        this.workers = workers;
        this.metrics = metrics;
    }

    /** Periodic job: never suppressed by an exception, never overlaps itself, never blocks the timer thread. */
    public ScheduledFuture<?> every(String job, Duration period, Duration timeout, Runnable body) {
        AtomicBoolean running = new AtomicBoolean();
        AtomicLong lastSuccessEpochSec = metrics.gauge("job.last.success.epoch.seconds",
                Tags.of("job", job), new AtomicLong(Instant.now().getEpochSecond()));

        Runnable guarded = () -> {
            if (!running.compareAndSet(false, true)) {     // previous run still going: skip, do not queue behind it
                metrics.counter("job.skipped", "job", job).increment();
                return;
            }
            try {
                workers.execute(() -> {
                    Timer.Sample sample = Timer.start(metrics);
                    String outcome = "success";
                    try {
                        body.run();                        // the body must honour its own deadline (timeout)
                        lastSuccessEpochSec.set(Instant.now().getEpochSecond());
                    } catch (Throwable t) {                // includes Error: log it, count it, keep the schedule alive
                        outcome = "failure";
                        log.error("scheduled job {} failed", job, t);
                    } finally {
                        running.set(false);
                        sample.stop(metrics.timer("job.duration", "job", job, "outcome", outcome));
                    }
                });
            } catch (RejectedExecutionException e) {       // worker pool saturated or shutting down
                running.set(false);
                metrics.counter("job.rejected", "job", job).increment();
            } catch (Throwable t) {                        // nothing may escape to the STPE, or the schedule dies
                running.set(false);
                log.error("scheduled job {} could not be dispatched", job, t);
            }
        };
        return timer.scheduleAtFixedRate(guarded, period.toMillis(), period.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override public void close() {
        timer.shutdownNow();                               // stop triggering; the worker pool is drained by its owner (J34)
    }
}
```

The heartbeat gets a dedicated thread, a tiny body with a strict timeout, and nothing else is ever scheduled on it:

```java
ScheduledExecutorService heartbeatTimer =
        Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("leader-heartbeat").daemon(true).factory());

heartbeatTimer.scheduleAtFixedRate(() -> {
    try {
        leaseClient.renew(leaseId, Duration.ofSeconds(2));          // timeout well below period (5 s) and TTL (15 s)
        lastRenewNanos.set(System.nanoTime());
    } catch (Throwable t) {
        log.warn("lease renew failed", t);                          // never rethrow from a periodic task
    }
}, 0, 5, TimeUnit.SECONDS);

// The leader must also police itself: stop acting as leader when the lease may have expired.
boolean stillLeader() {
    return System.nanoTime() - lastRenewNanos.get() < TimeUnit.SECONDS.toNanos(10);   // TTL minus a safety margin
}
```

The alert that would have caught the 14-hour outage in minutes (Prometheus rule):

```yaml
groups:
  - name: scheduled-jobs
    rules:
      - alert: ScheduledJobNotSucceeding
        expr: time() - job_last_success_epoch_seconds{job="price-cache-refresh"} > 180   # 3 x the 60 s period
        for: 1m
        labels: { severity: page }
        annotations:
          summary: "price-cache-refresh has not succeeded for {{ $value | humanizeDuration }}"
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `try/catch (Throwable)` inside each task | Schedule survives failures | Relies on every author remembering it | Minimum bar; not a standard on its own |
| Wrapper scheduler (above) | Uniform failure handling, metrics, overlap policy | One more internal library to own | Any team with more than a handful of jobs |
| Dedicated scheduler per liveness timer | Heartbeat latency independent of other jobs | One thread per critical timer | Leases, heartbeats, watchdogs |
| More threads in one shared STPE | Fewer delays on average | N long jobs still starve the heartbeat; hides the coupling | Only for many short, equal-priority timers |
| `scheduleAtFixedRate` | Stable average frequency | Catch-up bursts after an overrun | Sampling, heartbeats, metrics flush |
| `scheduleWithFixedDelay` | Guaranteed gap between runs; no bursts | Period drifts by the run time | Polling loops, refreshes that put load on a dependency |
| Framework scheduling (Spring `@Scheduled`, Quartz) | Cron expressions, error handlers that log and continue | Spring's default scheduler has one thread (`spring.task.scheduling.pool.size=1`), the same isolation problem | Fine, once the pool and isolation are configured deliberately |

### How the fix itself can fail

- **Catch-and-continue hides a permanently failing job.** The schedule stays alive and fails every minute for ever. The guard is the staleness alert: it fires on absence of success whatever the reason (suppressed task, exception loop, hung run, crashed pod, job never deployed).
- **Skip-if-running hides a hung run.** If the body never returns, `running` stays `true` and every trigger is skipped. Enforce a timeout inside the body (client timeouts, a deadline) and alert on `job.skipped` and on staleness.
- **Dispatching to a worker pool adds a rejection path.** A saturated pool drops runs; that is counted (`job.rejected`) and caught by staleness.
- **Dedicated heartbeat thread still stalls with the whole JVM.** A long safepoint, CPU throttling or a host freeze stops it too (J17, J20). The lease time-to-live must exceed the worst credible pause, and the leader must stop acting when its own monotonic clock says the lease may be gone; the resource being protected should check a fencing token.
- **Serving stale data silently.** Even with all of the above, decide what the cache does when it cannot refresh: a hard maximum age after which the entry is not served (or the pod reports not ready) is a product decision that should be explicit.

### Follow-ups

**1.** The run that throws completes the task's future exceptionally, and the executor does not reschedule it: all subsequent executions are suppressed. The worker thread is unaffected, other tasks continue, and nothing is printed, because `FutureTask` catches the throwable rather than letting it reach the thread's uncaught-exception handler. The only place the exception exists is inside the `ScheduledFuture`, which periodic-task code almost never reads (and `get()` on a healthy periodic task blocks for ever, so people are right not to call it naively). `afterExecute` can be overridden on a subclass to inspect the future and log, but the robust rule is simpler: a periodic task body must not let anything escape. Catch `Throwable`, not `Exception`: an `OutOfMemoryError` or `NoClassDefFoundError` in one run kills the schedule in exactly the same way.

**2.** Fixed rate schedules run *n* at `initialDelay + n × period` regardless of how long runs take. Runs never overlap; if a run overruns, later runs start late, and once the thread is free the missed triggers fire back-to-back until the schedule catches up. That burst can itself be an incident (18 refreshes of a downstream in a second). Fixed delay schedules the next run `delay` after the previous one *finishes*, so there is always a gap and no burst, but the effective period is `delay + run time` and drifts. Choose fixed rate when frequency matters and runs are short (heartbeats, sampling); choose fixed delay when the job loads a dependency or can be slow (polling, refresh). In both cases define the overrun policy explicitly: skip, queue, or run concurrently. The JDK gives "queue, serially"; the wrapper above implements "skip".

**3.** By thread and by duty. A liveness timer gets its own scheduler thread whose task does one small, bounded thing (renew, with a timeout shorter than the period). Long work never runs on a scheduler thread: the timer thread only triggers, and the body runs on a separate bounded worker pool with its own timeout. Budget the numbers: with a 15 s lease and a 5 s period, the leader tolerates two missed beats; the renew call timeout (2 s) plus the worst expected pause must fit inside the remaining margin. Then accept that isolation inside one process is not sufficient: GC pauses, throttling and VM freezes stop every thread, so the *protocol* must be safe when a beat is late (self-demotion on the leader's monotonic clock, fencing tokens checked by the storage layer).

**4.** `ScheduledThreadPoolExecutor` computes delays from `System.nanoTime()`, which is monotonic, so NTP (Network Time Protocol) steps, manual clock changes and daylight-saving transitions do not move its triggers. Three caveats. `java.util.Timer` schedules against wall-clock time, so a backward step delays its tasks and a forward step fires them in a burst; do not use it. Calendar-based schedules (cron expressions in Spring or Quartz) are wall-clock by definition: a daylight-saving change can skip a 02:30 job or run it twice, so run cron in UTC or make the job idempotent per logical date. And monotonic is not the same as "elapsed real time": on Linux the monotonic clock does not advance while the machine is suspended, and clock slewing changes its rate slightly, so a VM that was frozen for 60 s resumes with its timers 60 s behind real time. Leases must therefore be reasoned about with margins, never with exact equality between two machines' clocks.

**5.** "Once" in a distributed system means "at most one runner at a time, and idempotent if it runs twice". Options: (a) leader election, with only the leader's scheduler active (a Kubernetes `Lease` object or a coordination service); (b) a lock row in the database with an expiry, taken at trigger time (the ShedLock pattern: `UPDATE ... SET lock_until = now() + interval WHERE name = ? AND lock_until <= now()`), using database time, not pod time; (c) a job table claimed with `SELECT ... FOR UPDATE SKIP LOCKED`; (d) moving the job out of the service into a Kubernetes `CronJob` with `concurrencyPolicy: Forbid`, accepting that the platform documents that a run can occasionally be missed or duplicated. In every variant the job is idempotent (keyed by logical run, for example the business date) and, where it writes, uses a fencing token so a paused former holder cannot overwrite. Knowing that it ran: the job writes a completion record (`job_name, run_key, started_at, finished_at, outcome, rows`), exports last-success time, and the alert is on staleness from *outside* the 12 pods (the metrics system or an external dead-man's-switch check), because a job that never starts cannot report its own failure.

### What a weak answer misses

- The exact suppression rule and why nothing is logged (the exception lives in an unread future; the thread does not die).
- Catch-up bursts under fixed rate, and that the overrun policy is a design choice.
- That STPE is effectively a fixed pool (unbounded delay queue) and that scheduler threads should trigger, not work.
- Monotonic versus wall-clock time, and that a dedicated thread does not survive a whole-JVM stall.
- Alerting on absence of success ("time since last success") instead of on error logs.

Related: J31 (queue and pool growth rules), J34 (shutting schedulers down), J17 and J20 (whole-JVM stalls that delay timers), J30 (not blocking shared threads), J13 (deadlines inside job bodies).

---

## J34 — Deploys drop in-flight work

### The 60-second answer

Three separate defects add up to the 0.3%. `shutdownNow()` does not mean "finish quickly": it interrupts running tasks and *removes queued tasks from the queue*, returning them in a list that this code throws away. Tasks that swallow `InterruptedException` neither stop nor finish cleanly; they skip whatever blocking step was interrupted and carry on in an undefined state until the JVM exits underneath them. And the pod is still receiving traffic after SIGTERM because endpoint removal in Kubernetes is asynchronous, so new work arrives at a process that is tearing itself down. The Kafka duplicates are records processed but not committed when the consumer died. A correct shutdown is an ordered sequence with a time budget: stop being routed to, stop accepting, let in-flight work finish, stop polling and commit what was processed, drain executors with `shutdown()` plus a bounded `awaitTermination`, then close clients and pools, leaving margin before SIGKILL. Because a crash skips all of that, work must also be resumable or idempotent; graceful shutdown lowers the duplicate rate, idempotency makes duplicates harmless.

### Mechanism from first principles

What the three `ExecutorService` methods do:

| Method | New submissions | Queued tasks | Running tasks | Blocks the caller? |
|---|---|---|---|---|
| `shutdown()` | rejected | **still executed** | continue to completion | no |
| `shutdownNow()` | rejected | **removed and returned** as `List<Runnable>`; never run unless you run them | interrupted (best effort) | no |
| `close()` (JDK 19+) | rejected | still executed | continue | **yes, until terminated**; if the caller is interrupted it calls `shutdownNow()` and keeps waiting |

An interrupt is a request, not a kill. It sets a flag on the thread; blocking methods that support it (`sleep`, `wait`, `BlockingQueue.take`, `Future.get`, lock acquisition via `lockInterruptibly`) throw `InterruptedException` and *clear the flag*. Code that catches and ignores the exception has now erased the only evidence that shutdown was requested, so the next blocking call blocks normally and loops never exit.

What the current hook does to one order task, on a pod with a 30 s grace period:

```
t=0.00  SIGTERM -> JVM runs shutdown hooks (all hooks start concurrently, order unspecified)
t=0.01  hook: executor.shutdownNow()
          - 37 queued tasks removed from the queue, list discarded   -> those orders are lost
          - 16 running tasks interrupted
t=0.01  task #7 was in future.get() waiting for the payment call
          -> InterruptedException, swallowed by catch (InterruptedException e) {}
          -> continues with a null/unknown payment result and writes the order row anyway
t=0.02  hook returns; Spring/Kafka hooks are closing the DB pool and producer in parallel
t=0.03  task #7: "HikariDataSource has been closed"  or the JVM halts mid-statement
t=0.05  JVM exits: 29.95 s of the grace period unused
```

Meanwhile, outside the process:

```
t=0      API server marks the pod Terminating
         |-- kubelet: run preStop hook (if any), then send SIGTERM     (path 1)
         |-- endpoints controller: remove pod from EndpointSlices
              -> kube-proxy / ingress / mesh sidecars update routing     (path 2, asynchronous)
t=0..5 s  path 2 has not converged everywhere: new requests still arrive at this pod
```

Paths 1 and 2 race. A process that stops accepting connections the instant it sees SIGTERM turns that race into connection resets.

The Kafka duplicates: the consumer processed records up to offset N+k but the last committed offset is N. On an abrupt stop the group rebalances and the next owner restarts at N, re-processing k records. With auto-commit this is up to a whole commit interval of records.

Plausible arithmetic for 0.3%: each pod has about 50 orders in flight or queued at any instant, a deploy restarts each pod once, and a pod handles about 17,000 orders between deploys: 50 ÷ 17,000 ≈ 0.3%. The loss is proportional to in-flight work at the moment of the signal, which is why it is small, constant and present on every deploy.

### Diagnosis

1. **Correlate losses with pod termination.** Join failed or missing orders with pod names and termination timestamps (`kubectl get events --field-selector reason=Killing`). Losses cluster in the seconds after each `Killing` event.
2. **Check how long shutdown takes.** `kubectl get pod -w` during a deploy: if pods vanish in under a second, the grace period is not being used; if they sit for exactly 30 s and then exit with code 137, shutdown hangs and ends in SIGKILL.
3. **Log the discarded work.** One line of temporary instrumentation is decisive:

```java
List<Runnable> never = executor.shutdownNow();
log.warn("shutdownNow discarded {} queued tasks", never.size());
```

4. **Find swallowed interrupts.** `grep -rnE 'catch \(InterruptedException [a-z]+\) *\{ *\}' src/` plus a static-analysis rule (Sonar rule S2142, "InterruptedException should not be ignored", or an Error Prone check) for the non-trivial variants.
5. **Look for traffic after SIGTERM.** Access logs on a terminating pod showing requests after the shutdown log line, and client-side `connection reset`/502 from the ingress, prove the endpoint race.
6. **Kafka.** Compare the committed offset at shutdown with the last processed offset (log both), and watch `kafka-consumer-groups --describe` during a deploy: lag that jumps *backwards* in effect (records re-read) and rebalance log lines without a preceding commit are the duplicate signature.
7. **Reproduce.** Run constant load in staging, do a rolling restart, and reconcile orders accepted (201 responses) against orders persisted, and messages produced against distinct messages consumed. This test becomes the regression gate.

### Fix

**Immediate mitigation.** Replace `shutdownNow()` with `shutdown()` + `awaitTermination(20 s)`, add a `preStop` sleep, and fix the swallowed interrupts. That alone removes most of the loss.

**Durable fix: an ordered sequence with a budget.**

```
grace period 45 s (raised from 30 s)

 0 -  5 s   preStop sleep: pod still serves; routing converges; readiness now fails
 5 s        SIGTERM delivered
 5 - 25 s   phase 1  stop intake:   HTTP server stops accepting, finishes in-flight requests (<= 20 s)
                                    Kafka: stop polling, finish the current batch
 25 - 33 s  phase 2  drain:         executors shutdown() + awaitTermination; then shutdownNow() and persist leftovers
 33 - 38 s  phase 3  commit/flush:  consumer.commitSync(processed offsets); consumer.close(); producer.close(5 s)
 38 - 41 s  phase 4  close:         HTTP clients, DB pool, telemetry flush
 41 - 45 s  margin before SIGKILL
```

The order follows one rule: stop producers before consumers, and close a resource only after everything that uses it has stopped.

```yaml
# Deployment (fragment)
spec:
  template:
    spec:
      terminationGracePeriodSeconds: 45        # includes the preStop time
      containers:
        - name: orders
          lifecycle:
            preStop:
              exec:
                command: ["sh", "-c", "sleep 5"]   # or the native preStop sleep action on recent Kubernetes; verify your version
          readinessProbe:
            httpGet: { path: /actuator/health/readiness, port: 8080 }
            periodSeconds: 2
            failureThreshold: 1
```

```properties
# Spring Boot
server.shutdown=graceful
spring.lifecycle.timeout-per-shutdown-phase=20s
```

The executor and consumer part, written out in plain Java (in Spring this is a `SmartLifecycle` bean whose phase puts it after the web server stops and before the data source closes; a `ThreadPoolTaskExecutor` gets the same effect from `setWaitForTasksToCompleteOnShutdown(true)` and `setAwaitTerminationSeconds`):

```java
public final class GracefulShutdown {

    /** Returns tasks that never started, so the caller can persist or re-queue them. */
    static List<Runnable> drain(ExecutorService pool, Duration graceful, Duration forced) {
        pool.shutdown();                                        // no new tasks; queued tasks still run
        try {
            if (pool.awaitTermination(graceful.toMillis(), TimeUnit.MILLISECONDS)) return List.of();
            List<Runnable> neverStarted = pool.shutdownNow();   // interrupt stragglers, take back the queue
            if (!pool.awaitTermination(forced.toMillis(), TimeUnit.MILLISECONDS)) {
                log.error("executor did not terminate; tasks are ignoring interruption: {}", pool);   // toString() shows active/queued counts
            }
            return neverStarted;
        } catch (InterruptedException e) {
            List<Runnable> neverStarted = pool.shutdownNow();
            Thread.currentThread().interrupt();                 // restore the flag for our caller
            return neverStarted;
        }
    }
}
```

```java
// Kafka poll loop that shuts down cleanly. wakeup() is the one thread-safe KafkaConsumer method.
public void run() {
    try {
        consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                consumer.commitSync(processedOffsets(parts));   // commit before giving partitions away
            }
            @Override public void onPartitionsAssigned(Collection<TopicPartition> parts) { }
        });
        while (!stopping.get()) {
            ConsumerRecords<String, Order> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, Order> r : records) {
                handler.process(r);                             // idempotent on the record key / event ID
                markProcessed(r);                               // offset + 1 for that partition
                if (stopping.get()) break;                      // finish the current record, not the whole batch
            }
            consumer.commitSync(processedOffsets());
        }
    } catch (WakeupException e) {
        if (!stopping.get()) throw e;                           // expected only during shutdown
    } finally {
        try { consumer.commitSync(processedOffsets()); }
        finally { consumer.close(Duration.ofSeconds(5)); }      // leaves the group promptly
    }
}

public void stop() { stopping.set(true); consumer.wakeup(); }   // called from the shutdown sequence
```

Interrupt handling in tasks:

```java
// Wrong: erases the cancellation request
try { result = future.get(); } catch (InterruptedException e) { }

// Right, when the method can declare it: propagate
Result call() throws InterruptedException { return future.get(); }

// Right, when it cannot (Runnable.run): restore the flag and stop promptly, leaving state consistent
try {
    result = future.get();
} catch (InterruptedException e) {
    Thread.currentThread().interrupt();
    markOrderForRetry(orderId);            // durable, idempotent hand-back; do not continue with a half result
    return;
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `shutdown()` + bounded `awaitTermination`, then `shutdownNow()` | Queued and running work finishes; bounded time | Needs a budget and a plan for leftovers | Default for every executor |
| `shutdownNow()` first | Fast exit | Queued work dropped; running work in undefined state unless interrupt-safe | Only for work that is purely recomputable, or after the graceful wait expires |
| `close()` / try-with-resources | Simple, no leaked executors | Waits without limit; a stuck task stalls shutdown until SIGKILL | Short-lived scopes inside a request, not process shutdown |
| `preStop` sleep | Removes the endpoint race | Slows every rollout by the sleep time | Always, unless the ingress drains connections for you |
| Longer grace period | Long tasks can finish | Slower deploys and node drains; a hang costs the full period | When p99 task duration is known and bounded |
| Idempotent consumers + outbox | Correct under crash, SIGKILL and rebalance, not only under clean shutdown | Dedup storage, key design | Always for money and orders; shutdown hygiene is not a correctness mechanism |
| Static group membership (`group.instance.id`) | Fewer rebalances during rolling deploys | A dead pod's partitions stay assigned until `session.timeout.ms` | Large consumer groups with frequent deploys |

### How the fix itself can fail

- **The budget does not add up.** `preStop` time counts inside `terminationGracePeriodSeconds`. If the phases sum to more than the grace period, the last phases (commit, flush) are the ones cut off by SIGKILL, which is the worst place. Keep explicit margins and log the duration of each phase.
- **A hung task consumes the whole budget.** A task blocked in a non-interruptible call (a socket read without a timeout, `synchronized` entry) ignores `shutdownNow()`. Every blocking call needs its own timeout; closing the underlying resource is the last-resort cancel.
- **Hooks run concurrently.** Separate `Runtime.addShutdownHook` registrations run in parallel in unspecified order, so "my hook drains the executor" races with "the framework's hook closes the pool". Use one orchestrated sequence (one hook, or the framework's ordered lifecycle), not several independent hooks.
- **Signal never reaches the JVM.** If the container entrypoint is a shell script that does not `exec` the JVM, PID 1 is the shell, SIGTERM is not forwarded, and the JVM is killed at the end of the grace period having done nothing. Use `exec java ...` or an init process.
- **Readiness flips, but long-lived connections stay.** HTTP keep-alive, gRPC and WebSocket connections are not moved by endpoint removal. Send `Connection: close` / HTTP/2 GOAWAY during the drain phase.
- **Committing offsets for unprocessed records.** Committing "last polled" rather than "last processed" on shutdown converts duplicates into losses. Track processed offsets explicitly.

### Follow-ups

**1.** `shutdown()` starts an orderly shutdown: no new tasks are accepted (they go to the rejection handler), tasks already queued still run, running tasks are untouched, and the method returns immediately; you wait with `awaitTermination`. `shutdownNow()` attempts to stop: it interrupts worker threads, drains the queue and returns the tasks that never started, and also returns immediately; a running task stops only if its code responds to interruption. `close()`, added when `ExecutorService` became `AutoCloseable` in JDK 19, calls `shutdown()` and then waits until all tasks have completed, with no timeout; if the waiting thread is interrupted it calls `shutdownNow()`, continues waiting, and re-asserts the interrupt when it returns. It is the right tool for try-with-resources around a bounded piece of work (and for `newVirtualThreadPerTaskExecutor()` scopes) and the wrong tool for process shutdown under a deadline. For delayed tasks in a `ScheduledThreadPoolExecutor`, `shutdown()` by default still runs already-scheduled one-shot delayed tasks and cancels periodic ones (both policies are configurable).

**2.** `InterruptedException` means "someone asked this thread to stop what it is doing". There are two correct responses. Propagate it: declare `throws InterruptedException` and let the caller decide; this is right for library and helper code. Or, where you cannot propagate (inside `Runnable.run`, a callback), restore the status with `Thread.currentThread().interrupt()` and return promptly after leaving state consistent, so that code further up the stack and the executor can see it. Never swallow it, and never restore the flag and then keep looping on a blocking call, which just throws again immediately in a spin. Long CPU loops should poll `Thread.currentThread().isInterrupted()`. For I/O that ignores interrupts (classic socket streams, some drivers), cancellation is done by closing the socket or calling the driver's cancel (J12). The only code that may legitimately absorb an interrupt is the owner of the thread, at the top of its run loop, as part of exiting.

**3.** Outside in, producers before consumers: (1) take the instance out of routing (readiness fails, wait for propagation); (2) stop accepting new work at every intake: HTTP listener stops accepting and finishes in-flight requests, message consumers stop polling, schedulers stop triggering (J33); (3) drain internal executors, upstream stages before downstream stages, each with a bounded wait; (4) persist progress: commit offsets for records actually processed, flush producers and the outbox relay; (5) close outbound resources: HTTP clients, then the database pool, then telemetry exporters last so the shutdown itself is observable. Closing the connection pool before draining the executors is the classic inversion; it turns in-flight work into exceptions. Each step has a deadline taken from one overall budget that is smaller than the grace period.

**4.** When a pod is deleted, two things happen in parallel: the kubelet runs the `preStop` hook and then sends SIGTERM to the container's PID 1, and the control plane removes the pod from EndpointSlices, after which kube-proxy, ingress controllers and mesh sidecars each update their own routing. Nothing orders the second path before the first. Without a delay, the application sees SIGTERM while some load balancers still route to it. The `preStop` sleep (or continuing to serve for a few seconds after SIGTERM while reporting not-ready) covers that convergence window. The grace period clock starts at deletion and includes `preStop`, so a 5 s sleep in a 30 s period leaves 25 s for the application. Also align the layers above: the ingress or cloud load balancer has its own deregistration delay, which should be at least as long as the application's drain phase, and rolling-update settings (`maxUnavailable`, `minReadySeconds`) decide how many pods are draining at once.

**5.** Do not try to finish it; make it safe to abandon. For queued tasks: take the list returned by `shutdownNow()` and hand each item back to a durable place (do not acknowledge the source message, write a retry row, re-publish). For long-running tasks: design them as resumable units with checkpoints or small idempotent steps, so the next instance continues from recorded state; an order's progress belongs in a database row or saga state, not on a thread's stack. For messages: do not commit the offset, so the record is redelivered, and make the handler idempotent on a business key so the redelivery is harmless. For synchronous requests that cannot complete: return a retryable error before the deadline rather than a reset, and rely on the client's idempotency key. If a class of job genuinely needs minutes, give that workload its own deployment with a longer grace period, rather than stretching the grace period of a latency-sensitive service. In all cases count abandoned work per shutdown and alert when it is non-zero and not recovered.

### What a weak answer misses

- That `shutdownNow()` returns and drops the queued tasks, and that `close()` waits without a bound.
- That the endpoint removal race, not the executor, causes part of the loss, and that `preStop` time is inside the grace period.
- That shutdown hooks run concurrently, so independent hooks cannot implement an ordered sequence.
- That graceful shutdown reduces duplicates and loss but cannot eliminate them (SIGKILL, crashes, rebalances); idempotency and durable hand-back are the correctness mechanism.
- A deploy-under-load reconciliation test as the proof.

Related: J31 (rejection during shutdown), J33 (stopping schedulers), J09 and J12 (cancellation by interrupt and its limits), J29 (tasks waiting on tasks during drain), J38 (releasing buffers on channel close).

---

## J35 — Every deploy has a five-minute latency cliff

### The 60-second answer

A new JVM is slow for four independent reasons, and they need different fixes. (1) Classes on the request path are loaded, verified, linked and initialised lazily, on the first requests that touch them. (2) Code starts in the bytecode interpreter and is compiled in tiers, C1 (the fast, lightly optimising compiler) and then C2 (the optimising compiler), only after invocation counters cross thresholds; until then each request runs many times slower, and the compiler threads compete with request threads for CPU, often under a CPU limit. (3) Application state is cold: connection pools, TLS (Transport Layer Security) sessions, HTTP clients, caches. (4) The load balancer gives the cold pod a full share of traffic immediately. The plan, cheapest first: do not mark the pod ready until it has warmed itself with representative requests and filled its pools; give it CPU headroom during start-up; enable slow start in the load balancer and reduce the rollout batch; ship an ahead-of-time (AOT) cache built from a training run so classes arrive loaded and linked and, on JDK 25, with method profiles; fix autoscaling so it adds capacity before the peak. Checkpoint/restore and native image remove warm-up almost entirely but cost operability and, for native image, peak throughput, so they are reserved for services where the cheaper steps are not enough.

### Mechanism from first principles

The JVM's execution pipeline for one method (tiered compilation, default thresholds, simplified):

```
tier 0  interpreter                  collects invocation and back-edge counters
   |    ~200 invocations, or ~2,000 invocations+loop iterations combined      (Tier3InvocationThreshold / Tier3CompileThreshold)
   v
tier 3  C1 with full profiling       compiled quickly; records branch and receiver-type profiles; slower than tier 4 code
   |    ~5,000 invocations, or ~15,000 combined                               (Tier4InvocationThreshold / Tier4CompileThreshold)
   v
tier 4  C2                           inlining, escape analysis, speculation based on the tier-3 profile
   |
   +--> a speculation fails (uncommon trap) -> deoptimise -> back to tier 0, re-profile, recompile
```

Thresholds are scaled up dynamically when the compile queues are long, so on a busy, CPU-starved pod methods stay in slower tiers *longer*. Tiers 1 and 2 are C1 variants used for trivial methods or when the C2 queue is backed up.

Where the first minutes go on a typical Spring Boot service:

| Phase | What is happening | Typical magnitude | Fixed by |
|---|---|---|---|
| Class load / link / init on the request path | Thousands of classes first touched by the first requests: serializers, proxies, ORM metadata, lambdas, reflection data | Seconds of CPU, concentrated in the first requests of each endpoint | AOT cache / CDS, representative warm-up |
| Interpreter and C1 | Hot paths run 10–50× slower than final code (order of magnitude; workload-dependent) | Tens of seconds to minutes at production traffic | Warm-up, AOT method profiles, CPU headroom |
| JIT (just-in-time) compilation CPU | C1/C2 threads consume cores while compiling thousands of methods | Minutes when the pod is CPU-limited (J20) | No/raised CPU limit at start, fewer cold pods at once |
| Deoptimisation | Code compiled on an unrepresentative profile is thrown away when real traffic arrives | Latency spikes after "warm-up" appears complete | Representative warm-up |
| Cold application state | Empty connection pools, TLS handshakes, DNS, empty caches | First-request penalties of 50–500 ms per dependency | Eager init, pool pre-fill, cache priming |

The error-budget arithmetic for this fleet. 200 pods rolling 25% at a time means 50 cold pods per batch, four batches, about five minutes each: 20 minutes per deploy during which 25% of requests land on cold pods. Assume 10% of requests on a cold pod exceed the latency objective (p99 of 2 s implies the tail is very bad, p90 is somewhat bad):

```
bad fraction during a deploy = 25% of traffic * 10% slow          = 2.5% of requests
bad-request-minutes per deploy = 20 min * 2.5%                    = 0.5 "full-outage minutes"
budget at 99.9% over 30 days  = 43,200 min * 0.1%                 = 43.2 minutes
at 5 deploys per day          = 0.5 * 5 * 30                      = 75 minutes   -> budget exceeded by deploys alone
```

Autoscaling is the same problem with worse timing: the scaler reacts to load that already exists, the new pods arrive at the peak, and an even split sends them full traffic while they are at their slowest. CPU-based scaling then sees the cold pods burning CPU on compilation and scales out further.

### Diagnosis

1. **Confirm it is per-pod age, not the rollout itself.** Plot p99 by pod, with pod age on the x-axis. A cliff that follows each pod's start and is identical for autoscaled pods is warm-up; a cliff only during rollouts would point at connection draining (J34).
2. **Split the time.** Record a JFR (JDK Flight Recorder) file from process start: `-XX:StartFlightRecording:duration=10m,filename=/tmp/startup.jfr,settings=profile`. Then:

```
jfr summary /tmp/startup.jfr                 # event counts: jdk.ClassLoad, jdk.Compilation, jdk.Deoptimization
jfr print --events jdk.Deoptimization /tmp/startup.jfr | grep -E 'reason|method' | sort | uniq -c | sort -rn | head
jfr print --events jdk.Compilation   /tmp/startup.jfr | grep -c 'compileLevel = 4'
```

3. **Watch compilation live.** `jcmd <pid> Compiler.queue` shows methods waiting for C1 and C2; a long C2 queue minutes after start means the compiler is CPU-starved. `-Xlog:jit+compilation=debug` (or `-XX:+PrintCompilation`) logs each compile with its tier; lines marked `made not entrant` are deoptimisations.
4. **Class loading.** `-Xlog:class+load:file=/tmp/classload.log` with timestamps: count lines per 10 s bucket. A burst when the first real requests arrive shows how much is lazily loaded on the request path. `-Xlog:class+load` also prints the source, so `source: shared objects file` confirms a class came from the archive.
5. **CPU throttling.** `container_cpu_cfs_throttled_periods_total` rising steeply in the pod's first minutes means the compiler is being throttled (J20).
6. **Cold state.** Trace the first request per endpoint: spans for connection acquisition, TLS handshake and cache miss show the non-JIT share.

What "right" looks like: the latency curve tracks the count of tier-4 compilations per second falling towards zero; deoptimisation events cluster right after real traffic starts if warm-up was synthetic; throttling is high in the first two minutes.

### Fix

**Immediate (today, configuration only).** Gate readiness on warm-up, slow the traffic ramp, shrink the batch.

```yaml
# Deployment (fragment)
spec:
  minReadySeconds: 20
  strategy:
    rollingUpdate: { maxSurge: 10%, maxUnavailable: 0 }     # 20 cold pods at a time instead of 50
  template:
    spec:
      containers:
        - name: app
          resources:
            requests: { cpu: "2", memory: 3Gi }
            limits:   { memory: 3Gi }                       # no CPU limit, or a much higher one, so JIT is not throttled
          startupProbe:                                     # liveness and readiness do not start until this passes
            httpGet: { path: /actuator/health/liveness, port: 8080 }
            periodSeconds: 2
            failureThreshold: 60
          readinessProbe:                                   # the application flips this only after warm-up
            httpGet: { path: /actuator/health/readiness, port: 8080 }
            periodSeconds: 2
```

```java
/**
 * Spring Boot publishes ReadinessState.ACCEPTING_TRAFFIC only after all ApplicationRunner beans have returned,
 * and the embedded server is already listening on localhost while they run. So warm-up placed here happens
 * before the readiness probe can pass: fill pools, then replay representative read-only requests through the real stack.
 */
@Component
class WarmUp implements ApplicationRunner {

    private final WarmUpTraffic traffic;        // recorded, sanitised, read-only production requests
    private final DataSource dataSource;

    WarmUp(WarmUpTraffic traffic, DataSource dataSource) { this.traffic = traffic; this.dataSource = dataSource; }

    @Override public void run(ApplicationArguments args) throws Exception {
        try (Connection c = dataSource.getConnection()) { c.isValid(1); }     // plus Hikari minimumIdle = maximumPoolSize
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);     // hard cap: warm-up must not block a rollout
        int rounds = 0;
        while (System.nanoTime() < deadline && rounds < 20) {                 // ~10,000 calls per hot endpoint reaches tier 4
            traffic.replayOnce("http://localhost:8080");                       // through filters, serialisation, DB reads
            rounds++;
        }
    }
}
```

Load-balancer slow start, so that a newly ready pod's share ramps up instead of stepping to 1/N (Envoy cluster fragment; AWS Application Load Balancer target groups have a `slow_start.duration_seconds` attribute, and service meshes expose an equivalent warm-up setting):

```yaml
lb_policy: LEAST_REQUEST
least_request_lb_config:
  slow_start_config:
    slow_start_window: 120s
    aggression: { default_value: 1.0, runtime_key: slow_start.aggression }
```

**Durable (build pipeline): ship an AOT cache.** JDK 24 introduced the AOT cache (JEP 483, ahead-of-time class loading and linking); JDK 25 simplified its creation to one step (JEP 514) and added method profiles collected in the training run (JEP 515). Two-step form, valid on 24 and 25:

```
# 1. training run: record which classes are loaded and linked (and, on 25, method profiles)
java -XX:AOTMode=record -XX:AOTConfiguration=app.aotconf -cp app.jar com.acme.Main
# 2. assembly: build the cache from the recording (the application is not run)
java -XX:AOTMode=create -XX:AOTConfiguration=app.aotconf -XX:AOTCache=app.aot -cp app.jar com.acme.Main
# 3. production
java -XX:AOTCache=app.aot -cp app.jar com.acme.Main
```

One-step form on JDK 25:

```
java -XX:AOTCacheOutput=app.aot -cp app.jar com.acme.Main     # training run; the cache is assembled when it exits
java -XX:AOTCache=app.aot -cp app.jar com.acme.Main
```

Constraints that shape the pipeline: the cache is specific to the application class path, the JDK release and the OS/CPU architecture, and is silently ignored (in the default `auto` mode) if they do not match, so it must be built in the same image build that produces the runtime image and CI must assert that it was actually used (`-Xlog:aot`, or fail-fast with `-XX:AOTMode=on` in a smoke test). Class-path entries must be JAR files, and the training class path must equal, or be a prefix of, the production one. A Spring Boot executable JAR with nested JARs is not a plain class path, so extract it first (`java -Djarmode=tools -jar app.jar extract`, then run the extracted launcher JAR). The training run should exercise the same warm-up traffic as above, against stubbed or disposable dependencies, because only what the training run touches is cached.

**Autoscaling.** Scale on a leading signal (requests per pod, queue wait) with a lower target so capacity is added before saturation; keep a small over-provisioned buffer at peak hours; exclude cold pods' CPU from the scaling signal or use a stabilisation window so compilation CPU does not trigger more scale-out.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Readiness gate + representative warm-up | Removes most of the cliff; no platform change | Slower rollouts (30–60 s per pod); warm-up traffic to maintain | First, always |
| Slow-start load balancing | Cold pod gets little traffic; real traffic does the warming | Needs LB support; old pods carry more during the ramp | With warm-up, and especially for autoscaled pods |
| CPU headroom at start (no limit / start-up boost) | JIT finishes several times faster | Node-level contention if many pods start together | Whenever throttling shows in the first minutes |
| CDS / AppCDS archive | Faster class loading; works on older JDKs | Loads class metadata only; no linking, no profiles | Fleets not yet on JDK 24+ |
| AOT cache (JDK 24/25) | Classes loaded and linked at start; on 25, profiles let the JIT compile hot methods immediately | Training run in CI; cache tied to exact JAR set and JDK build; larger image | JDK 25 services with a measurable cliff |
| CRaC (checkpoint/restore) | Restores an already warm process, including compiled code, in tens of milliseconds | Not in mainline OpenJDK; needs a supporting JDK build and OS privileges; snapshot holds secrets and state | Scale-from-zero, very spiky autoscaling |
| GraalVM native image | No warm-up, small footprint, instant start | Closed world; lower peak throughput without profile-guided optimisation; long builds; different tooling | Functions, CLIs, small services where start-up dominates |

### How the fix itself can fail

- **Synthetic warm-up trains the wrong profile.** If warm-up exercises one request shape, C2 compiles for it (monomorphic call sites, never-taken branches pruned). Real traffic violates those assumptions, code deoptimises, and the cliff reappears one minute later. Use recorded, mixed traffic, and check `jdk.Deoptimization` counts after going ready.
- **Warm-up with side effects.** Replayed writes create orders, send emails or pollute metrics. Restrict to read-only requests or route to a sandbox tenant, and tag warm-up traffic so dashboards and downstreams can exclude it.
- **Warm-up load on dependencies.** 50 pods warming together send a burst to the database and caches. Stagger it (smaller batches) and rate-limit the replay.
- **A stale or mismatched AOT cache is ignored silently.** A changed dependency JAR, a different JDK patch build in the base image or different module options disable it and the cliff quietly returns. Guard with a start-up check and a metric (time from process start to ready, and p99 in the first minute, per release).
- **Slow start with too few pods.** During the ramp the remaining pods take the load; with `maxUnavailable` above zero or a small deployment this overloads the old pods.
- **No CPU limit plus dense nodes.** Start-up storms after a node failure can starve neighbours; cap concurrent starts (pod disruption budgets, surge settings) rather than throttling each JVM.

### Follow-ups

**1.** The interpreter executes bytecode one instruction at a time and collects counters; it is the slowest tier but needs no compile time. C1 compiles quickly with light optimisation; in tier 3 it also instruments the code to gather branch frequencies and receiver types, which makes tier-3 code slower than tier-1 code but provides the profile. C2 uses that profile for aggressive, *speculative* optimisation: inlining through virtual calls that have only been seen with one or two receiver types, removing branches never taken, eliminating allocations via escape analysis. The speculation is guarded by cheap checks; when a guard fails the code hits an uncommon trap and the frame is deoptimised back to the interpreter, the method is re-profiled and later recompiled with weaker assumptions. Triggers: a new receiver type at a call site assumed monomorphic; a branch taken for the first time; class loading that invalidates a class-hierarchy assumption (a second implementation of an interface appears); a null or range check that had never failed; class redefinition by an agent. Occasional deoptimisation is normal; a storm of it after warm-up means the profile was unrepresentative.

**2.** Class Data Sharing (CDS) maps a pre-parsed archive of class metadata into the process, so loading a class from the archive skips reading and parsing the class file; AppCDS extends that from JDK classes to application classes. The AOT cache builds on the same machinery: in JDK 24 it stores classes in a loaded *and linked* state, as observed in a training run, so they are available at start; the JEP reports start-up improvements of roughly 40% for a Spring sample application (treat that as indicative, measure your own). JDK 25 adds one-step creation and stores method execution profiles from the training run, so the JIT can compile hot methods as soon as the application starts instead of waiting for counters. What they do not give: in JDK 25 the cache does not contain compiled machine code, so compilation still happens and still costs CPU after start; nothing outside the training run's behaviour is cached; application state (pools, caches) is untouched; and classes defined by custom class loaders or generated at run time benefit less (check the release notes of your JDK for the exact scope, and for collector compatibility of the cached heap objects). It is a large reduction of phases 1 and 2 of the table, not an elimination.

**3.** Before the readiness probe passes: fill connection pools, perform one call to each dependency (DNS, TLS, authentication tokens), prime critical caches, then replay recorded production requests through the full stack via the loopback interface, enough times for hot methods to reach tier 4 (thousands of invocations each), and only then report ready. Pitfalls: unrepresentative mixes cause deoptimisation; a single-threaded warm-up does not exercise contended paths or lock inflation; replaying writes has side effects; too little time leaves the code in tier 3, which is *slower* than tier 1 and can make the first real minute worse; warm-up traffic distorts business metrics unless tagged; and warm-up lengthens rollouts and scale-out reaction time, which matters for autoscaling. Warm-up also rots: endpoints change and the recording does not, so regenerate it from sampled production traffic as part of the release process.

**4.** Three ways. Slow start: ramp a new endpoint's weight from near zero to full over a window (60–180 s), so it warms on a trickle of real traffic, which is perfectly representative. Load-aware balancing: least-request or latency-aware policies naturally send less to a slow pod, where round-robin sends it an equal share; power-of-two-choices least-request is a sensible default. Outlier tolerance: make sure outlier ejection and retries are configured so a cold pod's slow responses are hedged or retried elsewhere within a budget, rather than ejecting the pod (which just delays its warm-up). Also tune the rollout itself: smaller surge, `minReadySeconds`, and pausing between batches until the new pods' p99 has converged, so cold capacity never exceeds a few percent of the fleet.

**5.** When start-up or warm-up time is a first-order cost that tuning cannot remove: scale-to-zero or burst autoscaling where a pod must be useful within a second, very short-lived workloads, or extreme density requirements. CRaC (Coordinated Restore at Checkpoint) snapshots a warmed JVM, including JIT-compiled code, and restores it in tens of milliseconds. It is a separate OpenJDK project available in some vendor builds, not part of mainline JDK 25; it needs Linux checkpoint/restore support and privileges; the application must close and reopen sockets and files around the checkpoint; the snapshot contains heap contents (secrets, tokens, seeded random state), so it must be treated as sensitive and each restored instance must re-randomise and refresh credentials. GraalVM native image compiles the application ahead of time under a closed-world assumption: milliseconds to start, low memory, no warm-up. You give up dynamic class loading and unconstrained reflection (they need build-time configuration), Java agents and much runtime tooling, fast builds, and usually some peak throughput and GC choice compared with C2 on a warmed JVM, unless profile-guided optimisation is used. For a 200-pod steady service with an 80 ms warmed p99, neither is the first choice; warm-up, slow start and the AOT cache are.

### What a weak answer misses

- Separating class loading, JIT tiers, compiler CPU, deoptimisation and cold application state, each with its own fix.
- That JIT compilation needs CPU, and that a tight CPU limit stretches warm-up by minutes.
- Deoptimisation caused by unrepresentative synthetic warm-up.
- That the AOT cache in JDK 25 stores loaded/linked classes and profiles, not compiled code, and is tied to an exact class path and JDK build.
- The autoscaling feedback loop and the role of slow-start load balancing.

Related: J20 (CPU limits and compiler/GC threads), J37 (code cache and compilation), J39 (profiling, JFR), J40 (AOT cache and JDK 25 adoption), J34 (the other half of a clean rollout), J21 (footprint levers on JDK 25).

---

## J36 — Metaspace grows until the pod dies

### The 60-second answer

Class metadata lives in Metaspace, native memory that the JVM allocates per class loader and frees only when that *loader* dies. A class is never unloaded on its own: the garbage collector must find the defining class loader unreachable, which requires that no instance of any of its classes, no `Class` object, no reference to the loader itself and no thread context is still reachable, and then a collection that performs class unloading must run. The rules engine creates a new class (and typically a new loader) for every compiled Groovy expression and something keeps them reachable, so 40,000 classes a day accumulate until 512 MB is gone. The application-server case is the same mechanism at a coarser grain: one object reachable from outside the old web application pins the whole previous deployment. I would confirm the shape with class-loader statistics, find the retaining path from a heap dump (path to GC roots from one dead-looking loader), and then fix the design: compile each distinct expression once, cache it in a bounded cache, give evictable units their own loader so eviction actually frees metadata, and keep `MaxMetaspaceSize` as a fuse rather than a fix.

### Mechanism from first principles

What is in Metaspace: for each class, the JVM's internal class structure, method bytecodes and metadata, the constant pool, annotations, virtual and interface dispatch tables, and (in a separate region when compressed class pointers are on) the class structures themselves in the compressed class space. Java-level objects such as the `java.lang.Class` mirror and static fields live in the heap.

Allocation is by class loader. Each loader owns an arena of Metaspace chunks; metadata for its classes is bump-allocated there. There is no per-class free: when the loader is collected, its whole arena is returned.

```
GC roots (thread stacks, statics of live classes, JNI globals, live threads)
   |
   v
 some object  ----->  instance of Script4711  -----> Script4711.class  -----> InnerLoader@4711
                                                         ^                        |  (loader references all its classes)
                                                         |                        v
                                                  every class the loader defined, and their statics

 Any ONE strong path from a root to: an instance, a Class object, or the loader
 keeps the loader alive, and with it the metadata of ALL classes it defined.
```

Consequences:

- Classes of the boot, platform and application class loaders are effectively permanent, because those loaders are always reachable.
- A loader that defines 2,000 classes is all-or-nothing: one leaked object pins 2,000 classes.
- Unloading needs a collection that does class unloading. G1 does it at the end of a concurrent marking cycle and in full collections, not in ordinary young collections; ZGC and Shenandoah unload concurrently in their cycles. When committed Metaspace reaches the high-water mark (initially `-XX:MetaspaceSize`), the JVM triggers a collection (`Metadata GC Threshold`) and then raises the mark; before throwing `OutOfMemoryError: Metaspace` it performs a last-ditch full collection that also clears soft references. So an OOM means the loaders really are strongly reachable.
- One exception to loader granularity: hidden classes (JDK 15+, used for lambdas and by frameworks) can be unloaded independently of their defining loader when they are created as non-strong; those created with the strong option, which includes ordinary lambda proxy classes, live as long as the loader. Verify details for your JDK if you rely on this.

Arithmetic for the rules engine. A small generated script class with its closures costs on the order of 5–15 KB of metadata. At 40,000 classes a day:

```
40,000 classes/day * ~6 KB   = ~240 MB/day
512 MB / 240 MB per day      = ~2.1 days          (matches "every two to three days")
```

How Groovy produces this. `GroovyShell.evaluate(String)` or `parse(String)` compiles the text into a new class named `Script1`, `Script2`, ...; `GroovyClassLoader.parseClass` defines it in a fresh inner loader so that, in principle, each script can be unloaded separately. Each closure in the script is another class. If the code compiles the *same* expression on every evaluation, the class count grows with traffic, not with the number of distinct rules. Whether those classes can be unloaded depends on what still points at them: an application map of compiled scripts without a bound, a `Script` instance parked in a `ThreadLocal` on a pooled thread, Groovy's own per-class runtime metadata (meta-class registry and class-info caches, which have had retention bugs in some versions), or `java.beans.Introspector` caches.

The redeploy leak is identical in structure: the container drops its reference to the web application's loader, but something loaded by a *parent* loader (JDK or shared library) still holds an object whose class came from the application, so the entire old application stays loaded. Each redeploy adds another full copy.

### Diagnosis

1. **Establish the shape: many loaders or one fat loader?**

```
$ jcmd <pid> VM.classloader_stats
ClassLoader         Parent              CLD*               Classes   ChunkSz   BlockSz  Type
0x00000008010c5a48  0x00000008010a1f70  0x00007f3a9c1d2e30       1      6144      3912  groovy.lang.GroovyClassLoader$InnerLoader
0x00000008010c5a48  0x00000008010a1f70  0x00007f3a9c1d3f10       1      6144      3880  groovy.lang.GroovyClassLoader$InnerLoader
... (118,402 more lines of the same type)
0x0000000000000000  0x0000000000000000  0x00007f3b1c0f2a40    3120  20992000  18733312  <boot class loader>
Total = 118,611                                           141,870  912345088 650331112
```

   (Column layout varies slightly by release.) Tens of thousands of single-class `InnerLoader` rows: per-script loaders that are not dying. One application loader with a huge and growing class count: classes generated into a permanent loader, which can never be unloaded however clean the references are.

2. **Confirm growth and absence of unloading.** `jcmd <pid> VM.metaspace` (summary of reserved/committed/used, per-loader breakdown with options); `jcmd <pid> GC.class_histogram | grep -c 'Script[0-9]'`; and unified logging `-Xlog:class+load=info,class+unload=info:file=/var/log/app/classes.log`. Loads of `Script123456 source: file:/groovy/shell` with zero `unloading class` lines over a day is the leak signature. JFR (JDK Flight Recorder) carries the same data continuously: `jdk.ClassLoaderStatistics`, `jdk.ClassLoad`, `jdk.ClassUnload`, `jdk.MetaspaceSummary`.

3. **Rule out "just not collected yet".** Force a full collection in a canary (`jcmd <pid> GC.run`) and re-read the stats. If the loaders survive, they are strongly reachable.

4. **Find the retaining path.** Take a heap dump of live objects on a canary (`jcmd <pid> GC.heap_dump /dumps/meta.hprof`; the heap here is modest, see J18 for large heaps). In Eclipse MAT (Memory Analyzer Tool): open the histogram, filter `GroovyClassLoader$InnerLoader`, pick one instance, *Merge Shortest Paths to GC Roots → exclude all phantom/weak/soft etc. references*. The path names the pinning object in a few hops, for example:

```
groovy.lang.GroovyClassLoader$InnerLoader @ 0x7141a2c10
  '- <classloader> class Script88213 @ 0x7141a2f00
      '- <class> Script88213 @ 0x7141a3338
          '- value java.util.concurrent.ConcurrentHashMap$Node @ 0x7141a3390
              '- [5123] java.util.concurrent.ConcurrentHashMap$Node[65536] @ 0x7098812d0
                  '- table java.util.concurrent.ConcurrentHashMap @ 0x7098811f8
                      '- compiled com.acme.rules.RuleEngine @ 0x709880e40      <- an unbounded map of compiled scripts
```

   For the application server: find loader instances of the container's web-application loader type whose state is stopped (Tomcat marks them; MAT's *Class Loader Explorer* and *Duplicate Classes* reports list the same class name defined by several loaders), then run the same path-to-roots query on a stopped one.

5. **Native view.** With `-XX:NativeMemoryTracking=summary`, `jcmd <pid> VM.native_memory summary` shows the `Class` and `Metaspace` categories growing; this ties the leak to the container memory budget (J16).

### Fix

**Immediate mitigation.** Raise `MaxMetaspaceSize` enough to extend the interval, add an alert at 80%, and restart pods on that alert in a controlled rolling fashion. That is a stopgap with a ticket attached, not the fix.

**Durable fix 1: compile once per distinct expression, and bound the cache.** The key is the content of the expression, so identical rules across tenants and versions share one class.

```java
public final class ScriptCache implements AutoCloseable {

    private record Compiled(Class<? extends Script> type, GroovyClassLoader loader) { }

    private final CompilerConfiguration config = new CompilerConfiguration();
    private final Cache<String, Compiled> cache = Caffeine.newBuilder()
            .maximumSize(20_000)                              // sized from the number of live distinct rules, with headroom
            .expireAfterAccess(Duration.ofHours(24))
            .removalListener((String key, Compiled c, RemovalCause cause) -> { if (c != null) dispose(c); })
            .recordStats()
            .build();

    public Object evaluate(String source, Map<String, Object> variables) {
        Compiled c = cache.get(sha256(source), k -> compile(source));    // one compilation per distinct text
        Script script = InvokerHelper.createScript(c.type(), new Binding(variables));   // new instance per call: no shared state
        return script.run();
    }

    private Compiled compile(String source) {
        // One loader per script: evicting the entry makes exactly this script's classes unloadable.
        GroovyClassLoader loader = new GroovyClassLoader(ScriptCache.class.getClassLoader(), config);
        @SuppressWarnings("unchecked")
        Class<? extends Script> type = (Class<? extends Script>) loader.parseClass(source);
        return new Compiled(type, loader);
    }

    private static void dispose(Compiled c) {
        InvokerHelper.removeClass(c.type());                  // drop Groovy's meta-class registry and introspection entries
        try { c.loader().close(); } catch (IOException ignored) { }
    }

    @Override public void close() { cache.invalidateAll(); cache.cleanUp(); }
}
```

Rules for callers: never keep a `Script` instance, its closures or its `Class` in a `ThreadLocal`, a static field or a long-lived listener; pass data in and take plain values out. Verify `InvokerHelper.removeClass` and the cleanup behaviour against the Groovy version in use.

**Durable fix 2: do not generate classes for simple expressions.** If customer rules are arithmetic and comparisons, an interpreted expression language (one that evaluates a parsed tree, not generated bytecode) has no Metaspace footprint per rule and a much smaller attack surface. Reserve Groovy compilation for rules that need it.

**Durable fix 3: guardrails.**

```
-XX:MaxMetaspaceSize=512m        # fuse: fail with a clear OutOfMemoryError instead of growing into a kernel OOM kill
-XX:MetaspaceSize=256m           # initial high-water mark; avoids a string of early "Metadata GC Threshold" collections
-Xlog:class+unload=info:file=/var/log/app/class-unload.log:time,uptime
```

**The redeploy leak.** Fix the pin the path-to-roots shows (deregister the JDBC driver, stop the application's threads and executors, remove thread-locals, unregister MBeans and shutdown hooks in the application's stop callback), and prefer immutable deployments, a new process per version, over hot redeploy in production.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Bounded cache keyed by source hash, loader per script | Class count bounded by distinct live rules; eviction frees metadata | One loader object per script (a few KB of heap and metadata overhead each) | Default for user-defined scripts |
| Loader per tenant (all of a tenant's rules in one loader) | Fewer loaders; drop a tenant's code in one step | All-or-nothing: one changed rule means reloading the tenant, or garbage accumulates until the tenant loader is recycled | Tenants with many rules that change together |
| Single shared loader for all scripts | Simple | Nothing is ever unloaded | Only for a fixed, small rule set |
| Interpreted expression language | No class generation at all | Slower evaluation per call; less expressive | Simple predicates and formulas, the common case |
| Raise `MaxMetaspaceSize` | Time | Hides the slope; consumes container memory | Legitimately large, *plateauing* class counts |
| Scheduled restarts | Operational safety net | Masks the defect; deploy-time costs (J35) | Short-term only, with an owner and an end date |

### How the fix itself can fail

- **Cache too small: recompilation storm.** If live distinct rules exceed the bound, entries thrash: constant compilation (CPU), constant loader churn, and Metaspace fragmentation. Monitor hit rate and eviction count; size from data.
- **Eviction without unloading.** Removing the cache entry frees nothing if another reference remains (a `Script` in a thread-local, a closure captured by a scheduled task, Groovy runtime caches). The acceptance test is behavioural: load N scripts, evict them, force a collection, assert that the loaded-class count returns to baseline.
- **Hash-keyed sharing across tenants.** Sharing a compiled class is safe only if scripts are stateless and bindings are per call. Static state in a script would leak between tenants (J11 covers the context side).
- **Unloading lags.** With G1, unloading waits for a concurrent cycle; a quiet heap may not start one for a long time. Metaspace pressure does trigger collections at the high-water mark, but expect a sawtooth, and alert on the *post-collection* floor, not the peak.
- **Compressed class space fills first.** `OutOfMemoryError: Compressed class space` is a separate limit (`-XX:CompressedClassSpaceSize`, 1 GB by default, reduced when `MaxMetaspaceSize` is smaller); very large class counts can hit it before Metaspace as a whole.
- **Code cache follows.** Generated classes that become hot are JIT-compiled; if they never unload, their compiled code is never freed either (J37).

### Follow-ups

**1.** The class loader must be unreachable from every GC root, and since the loader, its `Class` objects and their instances all reference each other, that means none of these may be strongly reachable: no live instance of any class it defined; no reference to any of its `Class` objects (including from reflection caches, annotations or method handles held elsewhere); no reference to the loader object itself, including as a thread's context class loader or as the parent of another live loader; and no thread currently executing a method of one of its classes. Then a collection that performs class unloading has to run and discover this. Weak, soft and phantom references do not prevent unloading in the end, though soft references delay it until memory pressure. Classes defined by the three built-in loaders are never unloaded in practice.

**2.** The recurring ones: (a) `ThreadLocal` values on pooled threads whose class comes from the loader; the thread lives in a parent-owned pool, so the value lives for ever; (b) threads started by the application and never stopped (timers, executor workers), which pin both their `Runnable` and their context class loader; (c) static caches in parent-loaded libraries keyed by or holding application classes: bean-introspection caches, serializer and type caches, logging frameworks, `ResourceBundle` caches; (d) JDBC drivers registered with `java.sql.DriverManager` (a JDK class) by the application; (e) shutdown hooks registered with `Runtime` and never removed; (f) JMX MBeans, security providers and other registrations in JVM-wide registries; (g) listeners registered on long-lived objects; (h) JNI global references from native libraries; (i) for scripting engines, the engine's own per-class runtime metadata. The common factor: something with a *longer* lifetime than the loader holds a reference to something the loader defined.

**3.** Start cheap and narrow down. `VM.classloader_stats` over time tells you which loader *type* is accumulating and whether its instances are many-small or one-large. Class load/unload logging tells you what is being generated and that nothing is leaving. Then one heap dump from a canary and a shortest-path-to-GC-roots query, excluding weak and soft references, from a loader instance that should be dead; the first object on the path that belongs to longer-lived code is the pin. If several pins exist, fix one and repeat, because the next path only becomes visible once the first is gone. For redeploy leaks, the server's own "find leaks" diagnostics and MAT's duplicate-classes report shortcut the search. Prove the fix with the load-evict-collect-count test described above, in CI.

**4.** Three principles. Identity: key generated code by a stable content hash (plus compiler version and options), so the same source is never compiled twice. Bound: a size-limited, access-expiring cache whose capacity is derived from the number of distinct live artefacts, with hit rate, load count and eviction count exported. Lifetime granularity: put each independently evictable unit in its own class loader, because the loader is the unit of unloading; choose per script, per rule set or per tenant according to how they change together. Add admission control on compilation (rate-limit and size-limit per tenant; compilation is CPU-expensive and attacker-controllable), run instances statelessly, and treat the class count and Metaspace floor as service-level indicators. The same rules apply to any runtime code generation: proxies, serializers, expression compilers, generated mappers.

**5.** Yes, when the growth is bounded. A large application that legitimately loads 180,000 classes and then plateaus needs whatever that plateau costs plus headroom; setting the limit below it is self-inflicted. The limit also has a real purpose: by default Metaspace is unlimited, so without a cap a leak ends as a kernel OOM kill with no diagnostics (J16), while a cap yields a clear `OutOfMemoryError: Metaspace`, and a heap dump if `-XX:+HeapDumpOnOutOfMemoryError` is set. What is never right is raising the limit in response to a line that has a constant positive slope after full collections; that converts an every-three-days failure into an every-six-days failure and doubles the memory bill. The decision rule: look at loaded-class count and post-collection Metaspace usage over a week. A plateau justifies a higher limit; a slope requires a fix.

### What a weak answer misses

- That unloading is per class loader, so generating classes into a long-lived loader makes them permanent regardless of references.
- That class unloading only happens in certain collections, and how to tell "not yet collected" from "strongly reachable".
- The concrete pinning paths (thread-locals on pooled threads, parent-loader caches, driver registration, hooks, threads) and the path-to-GC-roots method for finding them.
- That a bounded cache only helps if eviction makes a loader unreachable; the need for a test that proves classes actually unload.
- A decision rule for when raising `MaxMetaspaceSize` is legitimate.

Related: J16 (native memory budget and NMT), J18 (finding leaks without a huge dump), J37 (generated code and the code cache), J03 and J11 (thread-local lifetimes), J35 (classes and start-up).

---

## J37 — "CodeCache is full. Compiler has been disabled."

### The 60-second answer

The code cache is the fixed-size region of native memory that holds everything the JVM executes as machine code: JIT-compiled (just-in-time) methods, the interpreter itself, stubs and adapters. Its size is reserved at start (`-XX:ReservedCodeCacheSize`, 240 MB by default with tiered compilation) and cannot grow. When an allocation fails, the JVM stops the compilers. Code already compiled keeps running, but nothing new is compiled: methods that become hot later, methods of newly generated classes, and, critically, methods whose compiled code is invalidated and discarded all run in the bytecode interpreter from then on. Over hours the fast code erodes and is replaced by interpretation, which is the 5× throughput drop with doubled CPU. Three weeks to fill, with 180,000 classes and continuous generation of lambda forms and proxies, says the cache is being filled by a steady stream of *new* code, so there are two fixes: size and monitor the cache properly (measure, set it to about twice the observed steady state, alert at 80%), and stop the application generating unbounded new code, because otherwise a larger cache only moves the failure from week three to week six.

### Mechanism from first principles

What is stored, and how it is segmented when the reserved size is at least 240 MB and tiered compilation is on (the default):

```
+------------------------------- ReservedCodeCacheSize (default 240 MB) --------------------------------+
| non-nmethod        | profiled nmethods                      | non-profiled nmethods                   |
| (~6-8 MB)          | (~half of the rest)                    | (~half of the rest)                     |
| interpreter,       | C1 code WITH profiling (tiers 2, 3):   | C1 tier 1 and C2 tier 4 code:           |
| runtime stubs,     | bigger, short-lived; replaced when     | optimised, long-lived                   |
| i2c/c2i adapters,  | the method reaches tier 4              |                                         |
| compiler buffers   |                                        |                                         |
+--------------------+----------------------------------------+-----------------------------------------+
  -XX:NonNMethodCodeHeapSize   -XX:ProfiledCodeHeapSize          -XX:NonProfiledCodeHeapSize
```

An *nmethod* is the JVM's name for a compiled Java method. Segments are fixed at start and are not resized at run time; exact default splits depend on the release and the number of compiler threads, so read them from `jcmd <pid> Compiler.codecache` rather than from memory. One segment can fill while another has room.

Life cycle of compiled code. A method is compiled at tier 3, later at tier 4; the tier-3 version becomes unused. Code is also invalidated ("made not entrant") when its assumptions break: a newly loaded class changes the class hierarchy, a speculative branch is taken, a class is redefined. Unused and invalidated code is dead weight until it is reclaimed. Reclamation has changed over time:

- Up to JDK 19 a dedicated *sweeper* thread scanned the cache, aged methods with a hotness counter and flushed cold or dead ones when space was short (`-XX:+UseCodeCacheFlushing`, on by default).
- From JDK 20 the sweeper was removed; unloading of dead and cold compiled methods is done by the garbage collector as part of its cycles, and code-cache pressure can itself trigger a collection.

In both designs, code belonging to classes that are still loaded and still used is not reclaimable, and code for classes that can never be unloaded (J36) stays as long as it is not judged cold.

Why throughput falls 5× instead of staying flat:

```
day 0-20    cache fills slowly: each day new generated classes become hot and are compiled
day 21      allocation fails -> "CodeCache is full. Compiler has been disabled."   (printed once)
            existing compiled code still runs  -> throughput initially almost unchanged
hours later - newly generated proxies / lambda forms / script classes: interpreter only
            - any deoptimised or invalidated hot method: cannot be recompiled -> interpreter
            - tier-3 (profiled, slow) methods can never be promoted to tier 4
            => a growing fraction of request time is interpreted (10-50x slower per method)
            => same work costs far more CPU -> CPU doubles, throughput / 5
```

The numbers fit a slow leak rather than a large application: 240 MB over 21 days is about 11 MB of net new compiled code per day. A stable application, even a very large one, reaches a plateau within hours or days of start. A straight line for three weeks means the *set of hot methods keeps changing*, which is what continuous class generation does. Each generated class brings methods; the hot ones are compiled; calls between interpreted and compiled code with a new signature add adapters to the non-nmethod segment; and if the generated classes are never unloaded, neither is their code.

### Diagnosis

1. **Confirm from the log.** The warning appears once, at the moment of failure, usually followed by a hint to raise `-XX:ReservedCodeCacheSize`. With a segmented cache, newer releases name the segment that filled (for example `CodeHeap 'non-profiled nmethods' is full. Compiler has been disabled.`); verify the exact text for your JDK and match on `Compiler has been disabled`.

2. **Read the cache state.**

```
$ jcmd <pid> Compiler.codecache
CodeHeap 'non-profiled nmethods': size=120032Kb used=119871Kb max_used=120030Kb free=160Kb
 bounds [0x00007f1e3c8c5000, 0x00007f1e43dfd000, 0x00007f1e43dfd000]
CodeHeap 'profiled nmethods': size=120028Kb used=97412Kb max_used=119996Kb free=22615Kb
 bounds [0x00007f1e35390000, 0x00007f1e3c8c5000, 0x00007f1e3c8c5000]
CodeHeap 'non-nmethods': size=5700Kb used=5311Kb max_used=5650Kb free=388Kb
 bounds [0x00007f1e34dff000, 0x00007f1e3506f000, 0x00007f1e35390000]
 total_blobs=71233 nmethods=68904 adapters=2210
 compilation: disabled (not enough contiguous free space left)
```

   `used ≈ size` on a segment and `compilation: disabled` are conclusive. `max_used` shows whether a segment ever hit its ceiling even if some space has since been freed.

3. **See what is in it.** `jcmd <pid> Compiler.CodeHeap_Analytics` gives a breakdown by age, tier and size; `jcmd <pid> Compiler.codelist` lists every compiled method. Group the code list by class-name pattern:

```
# the method name is the 4th column on current JDKs (compile id, tier, state, method, address range); check yours
jcmd <pid> Compiler.codelist | awk '{print $4}' | cut -d'(' -f1 \
  | sed -E 's/[0-9]+/N/g' | sed -E 's/\.[^.]+$//' | sort | uniq -c | sort -rn | head -20
```

   Thousands of entries under `java.lang.invoke.LambdaForm$MH`, `...$$SpringCGLIB$$...`, `jdk.proxy...`, or script class names identify the generator.

4. **Correlate with class growth.** `jcmd <pid> VM.classloader_stats` and the loaded-class count over the three weeks: a matching straight line ties this to J36.

5. **Prove the interpreter fallback.** A CPU profile (J39) taken after the event shows hot application frames as *interpreted* frames, and JFR (JDK Flight Recorder) shows `jdk.Compilation` events stopping at the time of the warning and a `jdk.CodeCacheFull` event.

6. **Trend.** Plot `used` per segment from JMX since start. A line through the points gives days-to-full; this is also the alert.

### Fix

**Immediate mitigation.** Restart (it already "fixes" it for three weeks), and raise the cache with the next rollout so the interval is longer than the release cadence while the real fix is made.

```
-XX:ReservedCodeCacheSize=768m        # hard upper limit is 2 GB; memory is reserved, then committed as used
-XX:+PrintCodeCache                   # prints usage at JVM exit: free sizing data from every restart
-Xlog:codecache=info                  # code cache events in unified logging; verify the tag set on your JDK
```

The reserved size is virtual address space; resident memory follows actual use. It still has to fit the container budget in the worst case (J16): heap + Metaspace + code cache + thread stacks + direct memory + allocator overhead.

**Monitor and alert.** The segments are ordinary JMX memory pools named `CodeHeap 'non-nmethods'`, `CodeHeap 'profiled nmethods'` and `CodeHeap 'non-profiled nmethods'` (a single `CodeCache` pool when unsegmented). Micrometer exports them as `jvm.memory.used` / `jvm.memory.max` with `area="nonheap"` and the pool name in the `id` tag.

```java
for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
    if (pool.getType() == MemoryType.NON_HEAP && pool.getName().startsWith("CodeHeap")
            && pool.isUsageThresholdSupported()) {
        pool.setUsageThreshold((long) (pool.getUsage().getMax() * 0.80));   // JMX notification at 80%
    }
}
```

```yaml
- alert: JvmCodeCacheNearlyFull
  expr: max by (pod, id) (jvm_memory_used_bytes{area="nonheap", id=~"CodeHeap.*"} / jvm_memory_max_bytes{area="nonheap", id=~"CodeHeap.*"}) > 0.80
  for: 15m
  labels: { severity: ticket }
- alert: JvmCodeCacheWillFillSoon
  expr: predict_linear(jvm_memory_used_bytes{area="nonheap", id="CodeHeap 'non-profiled nmethods'"}[2d], 5 * 86400)
        > jvm_memory_max_bytes{area="nonheap", id="CodeHeap 'non-profiled nmethods'"}
  for: 1h
  labels: { severity: ticket }
- alert: JvmCompilerDisabled               # from a log-based metric counting "Compiler has been disabled"
  expr: increase(jvm_compiler_disabled_log_lines_total[10m]) > 0
  labels: { severity: page }
```

**Durable fix: stop generating unbounded code.** Find the generator from the code list and make it produce a bounded number of classes:

```java
// Before: a new proxy class and a new method-handle chain for every request -> endless new code
Object handler = Proxy.newProxyInstance(new URLClassLoader(urls), new Class<?>[]{Handler.class}, new Tracing(target));
MethodHandle mh = lookup.findVirtual(type, name, sig).asType(generic).bindTo(target);     // built per call

// After: one generated artefact per (type, method), cached; per-call state is passed as an argument
private static final ClassValue<Map<String, MethodHandle>> HANDLES = new ClassValue<>() {
    @Override protected Map<String, MethodHandle> computeValue(Class<?> type) { return new ConcurrentHashMap<>(); }
};

MethodHandle handleFor(Class<?> type, String name, MethodType sig) {
    return HANDLES.get(type).computeIfAbsent(name + sig, k -> {
        try { return LOOKUP.findVirtual(type, name, sig).asType(sig.insertParameterTypes(0, Object.class)); }
        catch (ReflectiveOperationException e) { throw new IllegalStateException(e); }
    });
}
Object result = handleFor(target.getClass(), "apply", SIG).invoke(target, arg);           // target is an argument, not bound
```

The same principle for proxies (create per interface and loader, never with a fresh class loader per instance), for expression and script compilers (cache by source, J36), and for serializer and mapper generators (per type, not per call or per configuration object).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Raise `ReservedCodeCacheSize` (e.g. 512 MB–1 GB) | Removes the failure for a plateauing application; delays it for a leaking one | Memory budget; slightly worse instruction-cache/TLB locality when code is spread out | Always size from measurement; large monoliths need more than 240 MB |
| Bound the code generation | Removes the cause; also fixes Metaspace growth | Engineering time; needs ownership of the generator | Whenever usage grows linearly with uptime |
| Tune segment sizes individually | Fixes a single starved segment | Fragile across JDK versions; easy to get wrong | Only with evidence that one segment fills while others idle |
| `-XX:TieredStopAtLevel=1` (C1 only) | Much smaller code, fast warm-up | Significantly lower peak throughput | Tooling and short-lived processes, not a throughput service |
| `-XX:-TieredCompilation` (C2 only) | No profiled-code segment; less code | Slow warm-up (J35); default cache size drops to 48 MB | Rarely |
| Scheduled restarts before the fill date | Predictable, cheap | Hides the leak; every restart pays warm-up | Stopgap with an expiry date |
| Exit on compiler-disabled (watchdog or health check) | Fails fast instead of serving at 1/5 speed for days | A restart loop if the cause is start-up sizing | As a safety net once alerts exist |

### How the fix itself can fail

- **A bigger cache hides a faster leak.** Without the slope alert, a change that doubles code generation halves the time to failure and nobody sees it until the warning. Keep the `predict_linear` alert.
- **Container memory.** Code cache commit grows with use. A cache sized to 1 GB that actually fills adds up to 1 GB to resident memory; if the pod limit was computed for 240 MB, the failure becomes an OOM kill (J16).
- **Fixing the wrong segment.** Raising the total when the non-nmethod segment (adapters, stubs) is the one that fills changes little; read per-segment numbers.
- **Caching generated artefacts pins classes.** A cache keyed by `Class` with strong references keeps class loaders alive (J36). Use `ClassValue` or weak keys for per-class caches so the cache dies with the class.
- **Reclamation depends on the collector on newer JDKs.** Since code unloading is tied to GC cycles, a service that rarely collects reclaims code rarely; verify with the code-cache graph that used space falls after collections under your collector.
- **Assuming compilation resumes.** Even when space is freed and the compiler is re-enabled, the methods that were demoted must be re-profiled and recompiled, so recovery takes minutes and competes for CPU; do not treat "it recovered once" as a design.

### Follow-ups

**1.** Everything executable that the JVM generates: compiled Java methods from C1 and C2 with their metadata (relocation data, oop maps, debug and deoptimisation information, inline caches), the template interpreter, runtime stubs (arraycopy, intrinsics, safepoint and deoptimisation handlers), adapters that bridge calling conventions between interpreted and compiled code, native-method wrappers, and method-handle intrinsics. With the segmented code cache (on by default when the reserved size is at least 240 MB with tiered compilation) it is split three ways: non-method code, which is permanent; profiled methods, which are large, instrumented and short-lived; and non-profiled methods, which are optimised and long-lived. Segmentation keeps long-lived code compact (better instruction-cache and iTLB behaviour), makes scanning cheaper and reduces fragmentation, at the price that each segment has its own ceiling.

**2.** When an allocation fails, the JVM prints the warning once, stops accepting compilation tasks and, with code-cache flushing enabled, tries to reclaim space: cold, unused and invalidated compiled methods are discarded (by the sweeper on older releases, by the garbage collector from JDK 20). If enough space is freed, compilation is re-enabled. It may not resume, or may resume only briefly, because: nothing is reclaimable when almost all the code is live and recently used; code for classes that cannot be unloaded is only freed if judged cold; the free space is fragmented and a large method needs contiguous space (the `not enough contiguous free space` note above); the full segment differs from the one with free space; on collector-driven designs no suitable collection cycle has run; and older JDK 7/8-era builds had defects where the compiler stayed off or flushing thrashed. Even in the good case the application oscillates around 100% full, repeatedly discarding and recompiling code, which is itself a throughput problem. The design goal is never to reach full.

**3.** Size from measurement: run a soak with production-like traffic diversity until usage plateaus, read `max_used` per segment (`Compiler.codecache`, or `-XX:+PrintCodeCache` at exit), and set the reserved size to roughly 1.5–2× the plateau, within the 2 GB limit and the container budget. If there is no plateau, sizing is not the fix. Monitor continuously: per-segment used ÷ max from the JMX pools; the JFR events `jdk.CodeCacheStatistics`, `jdk.CodeCacheConfiguration` and `jdk.CodeCacheFull`; compilation counts and time from `CompilationMXBean` and `jdk.CompilerStatistics`; and the log line. Alert on a level (80%), on a trend (projected full within five days) and page on the disabled-compiler event. Put the cache size in the service's memory budget document so it is reviewed with heap changes.

**4.** Anything that keeps creating *new* hot methods. Proxies created per instance or with unstable cache keys (a fresh class loader, a new interface array or a new callback type each time) instead of per type. Method-handle pipelines assembled per call or per object: each distinct shape spins a new lambda-form class with its own compiled code. Lambdas or hidden classes defined dynamically in a loop. Script and expression compilation without caching (J36). Serializer, mapper and accessor generators invoked per configuration instance rather than per type. Hot redeploy or plugin reload that leaves old loaders alive, so old code is never freed. Beyond leaks, static bulk also matters: 180,000 classes with a wide set of warm endpoints legitimately need several hundred megabytes, tier-3 code is two to three times larger than tier-4 code for the same method, and heavy inlining of large generated methods (parsers, state machines) multiplies size.

**5.** A three-week leak cannot be waited out in a test, so detect the slope. (a) Soak test for 24–48 h with a traffic mix that rotates through the full breadth of endpoints, tenants and rule sets, and assert that code-cache usage, loaded-class count and Metaspace are flat over the last half of the run: a fitted slope above a threshold fails the build. (b) Accelerate: run the same soak with a deliberately small cache (for example `-XX:ReservedCodeCacheSize=64m`) so that an 11 MB/day leak hits the wall within the test, and so the alerts and the watchdog are exercised. (c) In production, the trend alert from day one: at 11 MB/day, a five-day projection would have fired in week two, a week before the incident. (d) Fleet review: a dashboard of code-cache used versus uptime across all services makes linear growers obvious. (e) A code-review rule and a test for generators: creating N instances must not create N classes.

### What a weak answer misses

- Why the degradation is gradual and severe: invalidated and newly hot code falls back to the interpreter and cannot be recompiled.
- That three weeks of linear growth indicates continuous code generation, so resizing alone only postpones the failure.
- Segments with independent ceilings, and reading per-segment usage rather than the total.
- That reclamation changed (sweeper removed in JDK 20, GC-driven unloading) and why compilation may not resume.
- Trend-based alerting and an accelerated soak test with a deliberately small cache.

Related: J36 (class generation and unloading), J35 (tiers, warm-up, deoptimisation), J16 (native memory budget), J39 (proving interpreted frames with a profiler), J17 (JVM-level stalls), J40 (flags and behaviour across JDK versions).

---

## J38 — `OutOfMemoryError: Direct buffer memory` at peak

### The 60-second answer

Direct buffers are native memory outside the Java heap, capped by `-XX:MaxDirectMemorySize`, which defaults to roughly the maximum heap size, so about 2 GB here. The JDK frees a direct buffer only after the garbage collector discovers that its small on-heap wrapper is unreachable, which is why a quiet heap makes exhaustion more likely: there is no collection to notice the garbage. Netty avoids depending on the collector by pooling buffers and reference-counting them: whoever uses a `ByteBuf` last must call `release()`. This gateway has two distinct problems that both end in the same error. One is a real leak, a code path that drops a buffer without releasing it, which the leak detector has already reported. The other is unbounded buffering: `channel.write()` never blocks, so responses for slow clients pile up in each channel's outbound buffer, in direct memory, until the limit is hit at peak. I would fix the leak using the detector's access trace, add backpressure with write-buffer watermarks and channel writability so the gateway stops reading from the backend when the client cannot keep up, evict clients that stay unwritable, set the direct-memory limits explicitly inside the container budget, and alert on used direct memory and pending outbound bytes.

### Mechanism from first principles

Two allocation and accounting paths can exist in one process:

```
                         ByteBuffer.allocateDirect(n)                    Netty PooledByteBufAllocator
                                   |                                               |
                     java.nio.Bits.reserveMemory(n)                    arena -> chunk (several MiB) -> pages/subpages
                     total + n <= MaxDirectMemorySize ?                            |
                        | no                                       new chunk needed: allocate direct memory
                        v                                             |                              |
        process pending Cleaners, then System.gc(),         "cleaner" path:                  "no cleaner" path (Unsafe):
        retry a few times with short sleeps                 ByteBuffer.allocateDirect        Netty's own counter, limit
                        | still no                          -> JDK accounting, JDK error     -Dio.netty.maxDirectMemory
                        v                                                                    -> OutOfDirectMemoryError
   OutOfMemoryError: Direct buffer memory
   (newer JDKs: "Cannot reserve N bytes of direct buffer memory (allocated: A, limit: L)")
```

Which Netty path is active depends on the Netty version, the JDK version and flags such as `io.netty.maxDirectMemory`, `io.netty.noPreferDirect` and whether Netty may use `Unsafe`; verify for your combination. Two practical consequences: the message in this scenario is the JDK's, so at least the allocations that failed were accounted by the JDK limit; and if both paths are in use, the worst-case native footprint is the *sum* of both limits, which matters for the container budget (J16).

Reclamation. A JDK direct buffer is a tiny heap object (`DirectByteBuffer`) with a `Cleaner` that frees the native block. The block is freed only after a collection finds the wrapper unreachable and reference processing runs the cleaner. Wrappers that have been promoted to the old generation wait for an old-generation or full collection. The JDK compensates by calling `System.gc()` when a reservation fails, and retrying; `-XX:+DisableExplicitGC` removes that safety net.

Netty's pooled buffers do not depend on the collector in the normal case:

```
allocate()   refCnt = 1        memory region taken from an arena chunk (or the thread-local cache)
retain()     refCnt + 1        another owner
release()    refCnt - 1        at 0: region returned to the pool immediately, reusable by the next allocate()

leak:        wrapper becomes unreachable with refCnt > 0
             -> the region is never returned; the pool must allocate new chunks to serve demand
             -> the leak detector (which tracks a sample of buffers with weak references)
                logs "LEAK: ByteBuf.release() was not called before it's garbage-collected"
                the next time it is consulted after a GC
```

Unbounded buffering, the second mechanism, has nothing to do with releasing correctly:

```
backend ---- 100 MB/s ---->  [ gateway ]  ---- client reads at 50 KB/s ---->  slow client
                              channel.write(buf) returns immediately
                              buf waits in ChannelOutboundBuffer (no size limit)
                              kernel send buffer full -> socket not writable -> queue grows
```

Arithmetic at peak: 40,000 connections, 3% of clients slow, each with 2 MB of response data pending:

```
40,000 * 0.03 * 2 MB = 2,400 MB  >  2 GB limit        -> allocation fails for everyone, including fast clients
```

Every one of those buffers is correctly reference-counted and would be released the moment it was written. The gateway has simply agreed to hold data on behalf of clients without a bound.

### Diagnosis

1. **Leak or backlog?** Plot used direct memory against active connections for a week. A leak rises monotonically and does not return to baseline off-peak. Buffering tracks connection count and slow-client share, and falls when they disconnect. This service probably has both: a rising floor with peaks on top.

2. **Measure direct memory from every accounting source.**

```
# JDK-accounted buffers (ByteBuffer.allocateDirect): JMX BufferPool "direct"
#   MBean java.nio:type=BufferPool,name=direct -> MemoryUsed, TotalCapacity, Count
#   Micrometer: jvm.buffer.memory.used{id="direct"}, jvm.buffer.total.capacity{id="direct"}, jvm.buffer.count{id="direct"}
# Native Memory Tracking (start the JVM with -XX:NativeMemoryTracking=summary)
jcmd <pid> VM.native_memory summary                    # direct buffers appear under "Other" on recent JDKs
```

```java
PooledByteBufAllocatorMetric m = PooledByteBufAllocator.DEFAULT.metric();
long pooledDirect = m.usedDirectMemory();              // bytes in chunks held by the pooled allocator
long nettyCounter = PlatformDependent.usedDirectMemory();   // Netty's own counter; -1 when Netty uses JDK accounting
```

   Netty's no-cleaner allocations do not appear in the JDK `BufferPool` bean, so a dashboard that only shows `jvm.buffer.memory.used` can read low while memory is exhausted.

3. **Locate the leak.** Run a canary (or staging under replayed traffic) with `-Dio.netty.leakDetection.level=advanced`; use `paranoid` only in tests, since it tracks every buffer. The report lists where the buffer was allocated and the recent places it was touched:

```
LEAK: ByteBuf.release() was not called before it's garbage-collected. See https://netty.io/wiki/reference-counted-objects.html for more information.
Recent access records:
#1:
    io.netty.buffer.AdvancedLeakAwareByteBuf.readBytes(AdvancedLeakAwareByteBuf.java:...)
    com.acme.gateway.AuthHandler.channelRead(AuthHandler.java:61)
Created at:
    io.netty.buffer.PooledByteBufAllocator.newDirectBuffer(PooledByteBufAllocator.java:...)
    io.netty.channel.nio.AbstractNioByteChannel$NioByteUnsafe.read(AbstractNioByteChannel.java:...)
```

   The last access record is usually the handler that should have released or forwarded the buffer: here `AuthHandler` rejects the request and returns without doing either. Because detection happens when the wrapper is collected, a quiet heap delays the reports; trigger a collection in the canary (`jcmd <pid> GC.run`) to flush them out.

4. **Measure the backlog.** Per channel, `channel.unsafe().outboundBuffer().totalPendingWriteBytes()` (event-loop thread only), or `channel.bytesBeforeWritable()`; aggregate into a histogram and a count of unwritable channels. A long tail of channels with megabytes pending is the slow-consumer signature.

5. **Heap dump as a cross-check.** Count `PooledUnsafeDirectByteBuf`/`PooledDirectByteBuf` instances and sum the capacities of `java.nio.DirectByteBuffer`; the dominator tree shows whether they hang off `ChannelOutboundBuffer` entries (backlog) or off application objects (retention).

### Fix

**Immediate mitigation.** Set the limits explicitly so behaviour is predictable, close connections that have been unwritable for too long, and if the leak is fast, restart on a schedule until the release fix ships. Raising the limit alone only delays both failures.

```
-Xmx2g
-XX:MaxDirectMemorySize=1g              # explicit, and included in the pod memory budget (J16)
-Dio.netty.maxDirectMemory=1073741824   # keep Netty's own limit consistent; semantics vary by version, verify
-Dio.netty.leakDetection.level=simple   # production default: samples about 1% of buffers
```

**Fix the leak: follow the ownership rule.** The component that uses a reference-counted object last releases it. A handler that consumes an inbound message and does not pass it on must release it:

```java
public class AuthHandler extends ChannelInboundHandlerAdapter {
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        boolean forwarded = false;
        try {
            if (!(msg instanceof HttpRequest req) || !authorised(req)) {
                reject(ctx);                              // writes a 401; the inbound message ends here
                return;
            }
            ctx.fireChannelRead(msg);                     // ownership passes to the next handler
            forwarded = true;
        } finally {
            if (!forwarded) ReferenceCountUtil.release(msg);   // every path that does not forward releases
        }
    }
}
```

`SimpleChannelInboundHandler` does the release automatically after `channelRead0`, which is right for terminal handlers and wrong for handlers that hand the message to another thread, which must `retain()` first and `release()` on every outcome, including rejection by the executor (J31).

**Fix the backlog: propagate backpressure.** Bound what each channel may buffer, and when the client side is not writable, stop reading from the backend. TCP flow control then pushes back on the backend.

```java
ServerBootstrap b = new ServerBootstrap()
        .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(256 * 1024, 1024 * 1024));
        // above 1 MiB pending the channel becomes unwritable; it becomes writable again below 256 KiB

/** Installed on the client-facing channel of a proxied connection. */
final class BackpressureHandler extends ChannelInboundHandlerAdapter {
    private final Channel backend;                        // the channel we read response data from
    private ScheduledFuture<?> evict;

    BackpressureHandler(Channel backend) { this.backend = backend; }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        boolean writable = ctx.channel().isWritable();
        backend.config().setAutoRead(writable);           // stop/resume reading from the backend
        if (!writable && evict == null) {                 // slow-client eviction: unwritable for 30 s -> close
            evict = ctx.executor().schedule(() -> {
                if (!ctx.channel().isWritable()) { slowClientsClosed.increment(); ctx.close(); }
            }, 30, TimeUnit.SECONDS);
        } else if (writable && evict != null) {
            evict.cancel(false);
            evict = null;
        }
        ctx.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (evict != null) evict.cancel(false);
        backend.close();                                  // do not keep pulling data for a client that has gone
        ctx.fireChannelInactive();
    }
}
```

With the watermark at 1 MiB, the worst case for 40,000 connections is bounded and computable: even if every connection were at the high mark, 40,000 × 1 MiB = 40 GiB would not fit, so a second, global guard is required: an admission limit on connections or on total pending bytes, sized so that `slow share × connections × high watermark` stays under the direct-memory budget (1,200 slow connections × 1 MiB ≈ 1.2 GiB here, so either a lower watermark of 256–512 KiB or a larger budget).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Raise `MaxDirectMemorySize` | Headroom for legitimate peaks | Container memory; delays but does not remove leaks or unbounded queues | After the budget is computed, never as the only change |
| Watermarks + `setAutoRead(false)` | Memory per connection bounded; end-to-end flow control | Throughput for slow clients drops to their pace; handler complexity | Any proxy or streaming server |
| Slow-client eviction / write timeouts | Frees resources held by clients that will never catch up | Some legitimate slow clients are disconnected | Public-facing gateways |
| Heap buffers instead of direct | Reclaimed by ordinary GC; no direct limit | Extra copy on socket I/O; GC pressure; larger heap | Small, low-throughput services |
| Unpooled direct buffers | No pool retention; simpler accounting | Allocation cost; reclamation depends on GC unless released explicitly | Rare; diagnostics |
| Leak detection `simple` in production, `advanced` on a canary, `paranoid` in tests | Continuous detection at low cost; precise traces where affordable | Sampling means a slow leak takes time to show; advanced/paranoid cost CPU and memory | Standard set-up |
| `-XX:+ExplicitGCInvokesConcurrent` (G1) | `System.gc()` from the direct-memory path runs concurrently rather than as a full pause | Reclaim is slower than a full collection | Services that keep JDK-accounted direct buffers |

### How the fix itself can fail

- **`autoRead(false)` and never re-enabled.** If the writability event is missed (handler removed, exception in the callback), the backend channel stalls for ever. Always re-evaluate on `channelWritabilityChanged`, and add an idle timeout on the backend side.
- **Backpressure shifts the queue upstream.** The backend now holds the data. That is correct, but the backend needs its own bound and timeouts, or the memory problem has only moved.
- **Aggregation defeats the watermark.** `HttpObjectAggregator` or a custom decoder that accumulates a full message before writing can hold tens of megabytes regardless of watermarks. Stream large bodies, and cap aggregation sizes.
- **Double release.** Fixing leaks by adding `release()` calls liberally produces `IllegalReferenceCountException` or, worse, use-after-free of a buffer that has been handed to another request. Follow the single-owner rule; run tests at `paranoid`.
- **Watermark too low.** A high mark below the size of typical writes makes channels flap between writable and unwritable, costing throughput. Size it above a typical response chunk.
- **Thread-local caches and many arenas.** The pooled allocator keeps per-thread caches and one arena per event loop by default; with many threads, retained-but-idle pool memory can be large. That is not a leak, but it consumes the budget; tune arena count and cache sizes if the idle floor is too high.
- **`-XX:+DisableExplicitGC`.** Commonly set fleet-wide; it removes the JDK's last attempt to reclaim direct memory before failing.

### Follow-ups

**1.** For JDK-allocated direct buffers the limit is `-XX:MaxDirectMemorySize`; if unset, the JVM chooses it automatically, in practice approximately the maximum heap size (what `Runtime.maxMemory()` reports). Every `ByteBuffer.allocateDirect` reserves against it and fails with `OutOfMemoryError` when the reservation cannot be satisfied after reference processing and an explicit GC. Netty's pooled allocator requests memory in chunks of several mebibytes per arena (the default chunk size changed across 4.1.x releases, so check yours), carves them into pages and sub-pages, and reuses regions as buffers are released. Depending on configuration it either creates those chunks through the JDK path, in which case the JDK limit applies, or through `Unsafe` without a cleaner, in which case Netty keeps its own counter limited by `io.netty.maxDirectMemory` (by default derived from the JDK's maximum) and throws its own `OutOfDirectMemoryError`. Memory mapped files and native libraries' allocations are covered by neither limit. For capacity planning, assume the two limits are additive unless you have verified that only one path is used.

**2.** Because JDK direct memory is freed as a side effect of heap collection. The on-heap footprint of a direct buffer is a few dozen bytes, so allocating gigabytes of direct buffers creates almost no heap pressure, and with a low allocation rate the collector runs rarely; unreachable buffers stay allocated natively until it does. Wrappers that survive into the old generation need an old-generation collection, which may be hours apart. The JDK's fallback (explicit GC and retry on reservation failure) is slow, pauses the allocating thread, and is disabled by `-XX:+DisableExplicitGC`. Pooled, reference-counted buffers are the answer to exactly this: release is explicit and immediate. The same quietness delays *leak reports*, since those are also produced when a wrapper is collected.

**3.** A `ByteBuf` starts with a reference count of 1. `retain()` increments it, `release()` decrements it, and at zero the memory returns to the allocator; using a buffer after that throws `IllegalReferenceCountException`. Derived buffers from `slice()` and `duplicate()` share the parent's count without incrementing it; `retainedSlice()`/`retainedDuplicate()` increment. The ownership rule: the last component to touch the object releases it. Inbound, a handler either passes the message on with `fireChannelRead` or releases it. Outbound, `write()` hands ownership to Netty, which releases after the bytes are written or the write fails. Usual leaks: an early `return` or exception path in an inbound handler; a message handed to another thread with `retain()` whose task is rejected or fails; a decoder that keeps a `retainedSlice` and drops the frame; application-level queues of buffers per connection that are not drained in `channelInactive`; converting to another object and forgetting the original; and tests or mocks that swallow messages.

**4.** Writes are asynchronous. `channel.write()` enqueues the buffer in the channel's `ChannelOutboundBuffer` and returns; `flush()` pushes as much as the socket accepts. When the client reads slowly, its TCP receive window closes, the kernel send buffer fills, the socket stops accepting bytes, and everything the application keeps writing accumulates in that unbounded queue, in direct memory. The backpressure mechanism is the write-buffer watermark pair: when pending bytes exceed the high mark the channel's `isWritable()` turns false and `channelWritabilityChanged` fires; it turns true again below the low mark. Netty does not stop you writing; the application must react: stop producing, which for a proxy means `setAutoRead(false)` on the source channel so that TCP flow control propagates to the origin. On HTTP/2 the same idea exists per stream through flow-control windows. Add time-based eviction, because backpressure alone lets a stalled client hold its buffer and a backend connection indefinitely.

**5.** Metrics: used direct memory from each source (JDK `BufferPool` direct bean, Netty allocator `usedDirectMemory`, Netty's platform counter) against the configured limit; number of active allocations and chunk count per arena; pending outbound bytes as a histogram plus the count of unwritable channels and time spent unwritable; slow-client evictions; count of `LEAK:` log lines; allocation failures; container resident memory against its limit. Alerts: used ÷ limit above 75% for ten minutes (ticket) and above 90% (page); any `LEAK:` line in production (ticket, with the trace attached); direct memory floor at the daily minimum rising week over week (leak trend); unwritable channels above a threshold share of connections (capacity or abuse signal). Dashboards should put direct memory next to connection count, since the ratio (bytes per connection) is the number that distinguishes a leak from load.

### What a weak answer misses

- That one error message covers two different defects, a missing `release()` and unbounded outbound buffering, with different fixes.
- That `write()` never blocks, so backpressure must be built with watermarks, writability events and `autoRead`.
- That JDK direct memory is reclaimed via garbage collection, and what `-XX:+DisableExplicitGC` does to that.
- That Netty may account for direct memory outside the JDK's counter, so one metric can read low while memory is exhausted and limits can add up.
- Sizing the limit inside the container memory budget, and a global bound in addition to the per-channel one.

Related: J16 (process memory budget, NMT), J02 (backpressure and admission control), J31 (rejection and ownership of retained buffers), J34 (releasing on shutdown and channel close), J18 (leak finding), J08 (reactive backpressure semantics).

---

## J39 — Find a 25% CPU regression in production

### The 60-second answer

I would not start by reading 140 commits. I would first split the extra CPU by *who* is burning it: application threads, garbage collection, JIT (just-in-time) compilation, or kernel time, because a dependency bump can move cost into any of them. Then I would run the old and the new release side by side as canaries on the same live traffic, profile both with a sampler that is not safepoint-biased (async-profiler attached at run time, or JDK Flight Recorder (JFR) started with `jcmd`, neither needs a restart), normalise by requests served, and read a differential flame graph: the frames that grew are the regression. The first profiler misled the team because samplers that can only observe threads at safepoints attribute time to the nearest safepoint poll rather than to the code that is actually hot. If the CPU profile points at the collector, I would follow with an allocation profile; if it points nowhere, a lock or wall-clock profile. Afterwards the durable changes are continuous profiling in production, an automated canary gate on CPU per request, and smaller releases with dependency bumps shipped separately.

### Mechanism from first principles

**Why safepoint-biased samplers lie.** A traditional sampling profiler built on the JVM Tool Interface call that returns stack traces for all threads (and the same goes for profilers built on periodic thread dumps) needs every thread at a safepoint, a point where the JVM knows the complete state of each frame. Compiled code can only stop at safepoint polls, which the JIT places at method returns and at the back-edges of loops it cannot prove short; it removes polls from counted loops and there are none inside inlined code. So the sample is taken not where the thread *was* when the timer fired, but where it next reached a poll.

```
compiled code of handle()                         timer fires here
  |-- parse(req)        [inlined, tight counted loop, no safepoint poll] ---X----------.
  |-- validate(req)     [inlined]                                                      |  thread keeps running
  |-- call audit.log()  <- first safepoint poll (a real call)            <-------------'  sample recorded HERE
  '-- return

  observed profile:  audit.log() "hot"          real cost: parse()
```

The more the JIT optimises a hot method, the fewer polls it contains, so the hottest code is the least visible. This also makes the profiler expensive, since each sample stops the whole JVM.

**How unbiased samplers work.** async-profiler has the kernel deliver a signal to the running thread after a fixed amount of CPU time (via `perf_events`, or per-thread timers) and walks that thread's stack inside the signal handler using HotSpot's `AsyncGetCallTrace` plus its own unwinding for native and kernel frames. The stack is captured at the interrupted instruction, whatever it is. Resolving that instruction to the exact inlined Java method requires debug information at non-safepoint locations; without `-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints`, small inlined methods may be folded into their caller, though the time is still attributed to the right compiled method. JFR's classic method sampler also avoids global safepoints: a sampler thread periodically suspends a limited number of running Java threads and walks their stacks asynchronously. JDK 25 revised this (JEP 518, cooperative sampling: the sampler records minimal state and the target thread reconstructs its own stack at its next safepoint, designed to keep bias minimal while being more robust), and added an experimental, Linux-only CPU-time sampler (JEP 509, event `jdk.CPUTimeSample`) driven by kernel CPU timers. Verify the details and flags against the JDK you run.

**Why percentages mislead when comparing.** If release N spends 100 CPU-seconds per 10,000 requests and release N+1 spends 125, a method that did not change drops from 20% to 16% of the profile. Compare absolute cost per request, not shares:

```
                      old (N)            new (N+1)          delta
requests profiled     600,000            600,000
CPU samples (10 ms)   60,000  (600 s)    75,000  (750 s)    +15,000 samples = +150 s = +25%
JsonMapper.write      9,000              9,100              +100      (noise)
Pattern.compile       300                11,800             +11,500   <- 77% of the regression
G1 GC threads         2,400              5,300              +2,900    <- 19% (allocation from the same change)
```

### Diagnosis

Work from coarse to fine; each step takes minutes and none needs a restart.

1. **Confirm and normalise.** CPU-seconds per 1,000 requests by release, same instance type, same time of day. Check that the traffic mix did not change (a new client, a new endpoint) and that pods are past warm-up (J35).

2. **Who burns the CPU?**

```
top -H -b -n 1 -p <pid> | head -40                 # per-thread CPU: application vs "GC Thread#", "G1 Conc#", "C2 CompilerThre"
jcmd <pid> Thread.print | grep -E '^"' | sed -E 's/^("[^"]+").* cpu=([0-9.]+)ms.*/\2 \1/' | sort -rn | head -20
pidstat -u -p <pid> 5 3                            # %usr vs %system
```

   GC threads up means allocation rate or live set changed (allocation profile next). Compiler threads permanently busy means a deoptimisation/recompilation loop or a full code cache (J37). High system time means syscalls: more I/O, more futex contention, or page faults.

3. **Canary pair.** Deploy N and N+1 as two small canary groups behind the same load balancer so they receive the same traffic at the same time. This removes time-of-day and traffic-mix noise, which is larger than 25% on most fleets.

4. **Profile both with async-profiler, same duration, same interval.**

```
# CPU profile, 2 minutes, collapsed stacks for diffing, plus a JFR-format copy for later analysis
asprof -d 120 -e cpu -i 10ms -o collapsed -f /tmp/new.collapsed <pid>
asprof -d 120 -e cpu -i 10ms -f /tmp/new.html <pid>                    # interactive flame graph

# if perf_events is unavailable in the container (seccomp, perf_event_paranoid), use the timer-based mode:
asprof -d 120 -e ctimer -o collapsed -f /tmp/new.collapsed <pid>       # no kernel frames, otherwise equivalent
```

   Attaching at run time uses the dynamic attach mechanism; on JDK 21+ this prints a warning about a dynamically loaded agent (JEP 451) but is allowed by default. For exact inlined frames, the few pods you *can* restart should run with `-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints`.

5. **Or with JFR, which is already in the JVM.**

```
jcmd <pid> JFR.start name=cpu settings=profile duration=120s filename=/tmp/new.jfr
jfr view hot-methods /tmp/new.jfr                                      # JDK 21+: top frames table
jfr print --events jdk.ExecutionSample /tmp/new.jfr | head -50
jfr summary /tmp/new.jfr                                               # which events, how many
```

6. **Differential flame graph.**

```
# classic FlameGraph tooling: input is two collapsed-stack files
./difffolded.pl -n /tmp/old.collapsed /tmp/new.collapsed | ./flamegraph.pl > /tmp/diff.svg
# recent async-profiler releases can also produce a differential graph with their converter (jfrconv --diff); check your version
```

   Red frames grew, blue shrank; width is the new profile. A wide red tower is the regression. When right, it looks like one or two towers that account for most of the 25%, not a uniform reddening.

7. **Follow-up profiles as indicated.** `asprof -e alloc` (or JFR `jdk.ObjectAllocationSample`) if GC time grew; `-e lock` (or JFR `jdk.JavaMonitorEnter`) if contention grew; `-e wall` if latency rose more than CPU.

8. **If the profile is diffuse**, bisect by construction: build old-code-with-new-dependencies and new-code-with-old-dependencies to split the dependency bump from the 140 commits, then bisect commits against a replay load test: log2(140) ≈ 7.1, so eight builds at most.

### Fix

**Immediate mitigation.** A fleet-wide 25% CPU increase eats autoscaling headroom. If the regression is not found within the hour, roll back (or scale out and pin the previous version on most pods) and continue the investigation on the canary pair. Rollback first is the right default because the canary method does not need the bad release to be fully deployed.

**The code fix** depends on what the red tower is. A representative example, matching the table above: a validation change that compiles a regular expression per request and builds strings for a debug log:

```java
// Regression: compiles the pattern and formats the message on every call
boolean validSku(String sku) {
    log.debug(String.format("validating sku %s for tenant %s", sku, tenant()));
    return sku.matches("[A-Z]{3}-\\d{6}(-[A-Z0-9]{2})?");          // String.matches -> Pattern.compile each time
}

// Fix: compile once; let the logger skip formatting when the level is off
private static final Pattern SKU = Pattern.compile("[A-Z]{3}-\\d{6}(-[A-Z0-9]{2})?");

boolean validSku(String sku) {
    log.debug("validating sku {} for tenant {}", sku, tenant());
    return SKU.matcher(sku).matches();
}
```

Other frequent findings and their fixes: a dependency whose new default enables an expensive feature (turn it off or configure it); a call site that became megamorphic because a new implementation was added, so the JIT stopped inlining it (restructure the hot path); exceptions used for control flow (stack-trace filling shows as `fillInStackTrace`); a method that grew past the JIT's inlining size limits; an object mapper or client constructed per request instead of shared.

**The durable fix: make this a 10-minute investigation next time, and usually an automatic one.**

```yaml
# Canary analysis gate (illustrative): compare the canary with a baseline group running the previous version
metrics:
  - name: cpu_seconds_per_1k_requests
    query: sum(rate(container_cpu_usage_seconds_total{group="$GROUP"}[5m])) / sum(rate(http_server_requests_seconds_count{group="$GROUP"}[5m])) * 1000
    fail_if: canary > baseline * 1.05          # 5% tolerance, evaluated over 30 minutes after warm-up
  - name: allocation_bytes_per_request
    fail_if: canary > baseline * 1.10
  - name: p99_latency_seconds
    fail_if: canary > baseline * 1.10
```

Plus continuous profiling: a profiler agent or periodic JFR recording on a small percentage of pods of every service, stored with the release version as a label, so "diff this release against the last one" is a query and not an incident task.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| async-profiler, attached on demand | Unbiased CPU profile with Java, native and kernel frames; alloc, lock and wall modes; no restart | A native agent in production; needs `perf_events` or a timer fallback; attach permissions | Default investigation tool on Linux |
| JFR (`settings=profile`) | Built in, supported, low overhead; rich events (GC, allocation, locks, I/O, exceptions) | Java frames only in the sampler; classic sampler is not strictly CPU-time based; fewer samples with many threads | Always-on recording and first look |
| JFR CPU-time sampling (JDK 25) | CPU-time-accurate samples inside JFR | Experimental, Linux only | Canary pods on JDK 25, after verification |
| `perf` with a JIT symbol map | Whole-system view, hardware counters | Awkward Java symbolisation; no inlined frames without extra work | Kernel- or hardware-level questions (J23, J24) |
| Canary pair on live traffic | Removes traffic and time noise; exact attribution to the release | Two deployment groups; needs traffic volume for significance | Any fleet-wide regression |
| Bisecting 140 commits | Finds the commit even when the profile is diffuse | Up to eight build-and-load-test cycles | After profiling fails to localise |
| Rollback first | Stops the cost immediately | Delays the features in the release | Default when headroom is at risk |

### How the fix itself can fail

- **Comparing profiles from different conditions.** Different traffic, pod age, instance type or JIT state produce differences larger than the regression. Use the simultaneous canary pair, identical durations and intervals, and pods of similar uptime.
- **Reading a percentage diff.** Normalise by requests; otherwise unchanged code appears to "improve".
- **Missing non-Java cost.** A profile limited to Java frames cannot show time in the collector, the JIT, native libraries or the kernel. Use a profiler that sees all threads and native frames, or at least check per-thread CPU first.
- **Profiler restrictions in containers.** `perf_event_open` is often blocked by seccomp or `perf_event_paranoid`; the timer-based mode works without it but loses kernel frames. Know which mode produced the profile.
- **Profiling overhead and risk.** Very short intervals or allocation profiling at fine granularity add measurable load; a native agent can, rarely, crash a JVM. Profile canaries, keep the default interval, and limit the number of pods.
- **A noisy gate that people learn to ignore.** A 5% threshold on a metric with 8% run-to-run noise fails randomly. Measure the noise first, compare against a concurrent baseline group rather than history, and require a sustained difference.
- **Fixing the symptom.** Removing one hot frame without understanding why it became hot (for example the JIT stopped inlining) leaves the cause in place for the next call site.

### Follow-ups

**1.** Because they can only observe a thread at a safepoint, and safepoint polls are not evenly distributed through compiled code. The JIT eliminates polls in counted loops and inlined bodies, the very places where hot code lives, so when the profiler asks for a sample each thread runs on until its next poll and is recorded there. Time is therefore charged to whatever follows the hot region: the next out-of-line call, a loop back-edge of an outer loop, a method exit. The distortion is systematic, not random, so more samples do not help. In addition, bringing all threads to a safepoint for each sample adds pause time proportional to time-to-safepoint (J17), which perturbs the application being measured. That is what happened here: the method the old profiler blamed was simply the first poll after the real hot spot.

**2.** async-profiler samples on CPU time via kernel events or timers, walks stacks at arbitrary instructions, and shows Java, JVM-internal, native-library and (with `perf_events`) kernel frames for every thread, including GC and compiler threads; it also has allocation, lock, wall-clock and native-memory modes. Typical overhead at the default interval is low single-digit percent. It is a third-party native agent and Linux/macOS only. JFR is part of the JDK and designed for continuous production use, typically around 1% with the default settings and somewhat more with `profile`; its sampler reports Java stacks of threads executing Java code (plus a separate native-method sample event), samples on a wall-clock period rather than consumed CPU time, and examines a bounded number of threads per period, so it under-represents very wide thread pools; it does not show collector or compiler CPU as stacks but reports them as events. Its strength is correlation: GC, allocation, lock, I/O, exception and compilation events on the same timeline. JDK 25's CPU-time sampler narrows the gap but is experimental. In practice: JFR always on, async-profiler for the targeted before/after comparison.

**3.** Hold everything constant except the release: two canary groups, same traffic, same hardware, same uptime, same profiler settings, same duration. Normalise each profile to samples per request. A differential flame graph is drawn from the two sets of collapsed stacks: frame width shows cost in one profile (usually the new one) and colour shows the change relative to the other, red for more samples, blue for fewer. You read it by looking for wide, strongly red towers and following them down to the first frame that belongs to your code or to the bumped dependency. Two caveats: a frame that exists only in the old profile has no width in a graph drawn on the new one, so also render the inverse diff; and renamed or newly inlined methods appear as one tower vanishing and another appearing, which is a relabelling, not a change in cost. Back the picture with numbers: a table of the top frames by absolute delta in CPU-milliseconds per request.

**4.** A CPU profile answers "where do the cycles go" and is the right tool for cost per request, saturation and efficiency regressions; it is blind to waiting. A wall-clock profile samples all threads regardless of state and answers "where does the time go" for latency: time blocked on I/O, locks, pool queues and sleeps appears, so it explains a slow request that uses little CPU. An allocation profile answers "who creates the garbage": it explains CPU that shows up in collector threads, memory-bandwidth effects and GC frequency, which a CPU profile shows only as anonymous GC work. A lock profile answers "who waits for whom" and explains poor scaling with cores. For a 25% CPU-per-request regression: CPU profile first; if a good share of the delta is in GC threads, allocation profile; if CPU rose because of spinning or contention, lock profile; wall-clock only if latency changed out of proportion to CPU.

**5.** Layered controls. (a) Continuous profiling in production with release labels, so any regression can be diffed immediately. (b) An automated canary gate on CPU per request, allocation per request and tail latency against a concurrent baseline, which would have stopped this release at 1% of traffic. (c) A macro performance test in the pipeline: replayed production traffic against a dedicated, quiet environment, several runs, with a statistical comparison to the previous build; micro-benchmarks (JMH, the Java Microbenchmark Harness) only for a few known hot paths, since they did not catch this one. (d) Release hygiene: 140 commits plus a dependency bump in one release is the process defect; ship dependency upgrades on their own, and keep releases small enough that the cause is obvious from the diff. (e) Budgets: a per-service CPU-per-request budget on the team dashboard, reviewed like an error budget. (f) Review heuristics for hot paths: regex compilation, per-request object construction, logging argument evaluation, reflection, exceptions for control flow.

### What a weak answer misses

- First splitting CPU by application, GC, JIT and kernel before profiling application code.
- The mechanism of safepoint bias (poll placement and elimination), not just the phrase.
- Normalising by requests and comparing absolute cost, and controlling for traffic with a simultaneous canary pair.
- Choosing the profile type to match the question (CPU, allocation, lock, wall-clock).
- Practical constraints: runtime attach without restart, container restrictions on `perf_events`, debug information for inlined frames.
- Turning the incident into a delivery gate and continuous profiling.

Related: J17 (safepoints and time-to-safepoint), J23 and J24 (hardware-counter profiling), J35 (warm-up as a confounder), J37 (compiler disabled as a cause of CPU growth), J15 and J14 (allocation-driven GC cost), J40 (performance baselines during an upgrade).

---

## J40 — Moving 300 services from JDK 17 to 25

### The 60-second answer

I would run this as a programme with four ordered tracks, not as 300 independent upgrades. Track one is inventory and static scanning, so breakage is found from artefacts rather than from incidents: internal-API use, deprecated-for-removal APIs, bundled bytecode libraries, agents, JVM flags. Track two is the toolchain: build tools, plugins, bytecode libraries, agents and base images must work on 25 before any service can. Track three moves shared libraries to "tested on 17 and 25, compiled for 17". Track four moves services in two separate steps: first *run* the unchanged, 17-targeted artefact on a 25 runtime behind a canary with performance baselines, then, once it is stable, *compile* for 25. Separating run from compile keeps every step reversible and changes one variable at a time. Progress and risk are tracked with a burn-up by stage, leading indicators (library readiness, canary rollback rate, performance deltas, exceptions granted) and explicit stop rules. The unowned 10% get an owner or a decommission decision in the first month. The last deliverable is a paved path (toolchains, a CI job on the next JDK, standard images) so the next upgrade is routine.

### Mechanism from first principles

Why a JDK upgrade breaks things at all: several different contracts change, and each is detected differently.

| Contract | What changed between 17 and 25 (examples) | Typical symptom | Found by |
|---|---|---|---|
| Class-file format | Version 61 (17) → 69 (25); every release adds one | Bytecode tools reject the class: `Unsupported class file major version 69` | Scanning dependencies for bundled bytecode libraries and their versions |
| API surface | Security Manager permanently disabled (JDK 24); `Thread.stop` throws (JDK 20); finalization deprecated for removal (JDK 18); other removals | `UnsupportedOperationException`, `NoSuchMethodError` | `jdeprscan --for-removal`, compiling with `--release 25` |
| Integrity defaults | Dynamic agent loading warns (JDK 21); `sun.misc.Unsafe` memory access deprecated (23) and warns at run time (24); native access warns unless enabled (24) | New stderr warnings today; errors in a later release | `jdeps --jdk-internals`, start-up log scan, running with the strict settings in CI |
| Runtime behaviour and defaults | UTF-8 default charset (JDK 18); generational ZGC only (24); locale-data updates; TLS and crypto defaults; obsolete JVM flags; JIT and GC ergonomics | Wrong characters, different latency or footprint, `Unrecognized VM option`, handshake failures | Canary with baselines; flag linting; targeted tests |
| Build-tool behaviour | Annotation processors no longer run implicitly by default from JDK 23 (verify for your build tool) | Generated code missing, compile errors in code using Lombok or mappers | Building on 25 in CI |

Strong encapsulation of JDK internals (JEP 403) arrived *in* JDK 17, so a fleet already on 17 has paid most of that cost; what remains are the `--add-opens` flags accumulated then, which should be inventoried and reduced, not copied forward.

The dependency order is forced by what loads what:

```
            +--------------------------------------------------------------------------+
  wk 1-4    |  INVENTORY: scan 300 services + 40 libraries; owners; risk tiers         |
            +--------------------------------------------------------------------------+
  wk 2-8    |  TOOLCHAIN: build tools/plugins, bytecode libs, agents, base images,     |
            |             CI matrix (17 + 25), flag linter, golden JVM options         |
            +--------------------------------------------------------------------------+
  wk 4-12   |  LIBRARIES: 40 shared libs green on 17 AND 25, still compiled for 17     |
            +--------------------------------------------------------------------------+
  wk 6-22   |  SERVICES, step A "run on 25": same artefact, new runtime image, canary  |
            |     pilot 5 (wk 6-8) -> 30 (wk 9-12) -> 120 (wk 13-18) -> 115 (wk 19-22) |
            +--------------------------------------------------------------------------+
  wk 14-26  |  SERVICES, step B "compile for 25": --release 25, new language/APIs      |
            |  LIBRARIES raise their target only after the last consumer leaves 17     |
            +--------------------------------------------------------------------------+
  wk 20-26  |  TAIL: unowned services, exceptions, decommissions; remove 17 images     |
            +--------------------------------------------------------------------------+
```

Capacity arithmetic: the peak wave is 120 services in six weeks, 20 a week. No central team can hand-hold that, so the migration must be self-service: a bot-raised pull request that changes the base image, an automatic canary with pass/fail criteria, and a playbook for the known failures. The central team's capacity goes to the toolchain, the shared libraries and the hard 10%.

### Diagnosis

"Diagnosis" here is the inventory: find breakage before run time, per category, with commands that can run across every repository and artefact.

```
# 1. JDK-internal API use (sun.misc.Unsafe, sun.*, jdk.internal.*), including dependencies
jdeps --jdk-internals --multi-release 25 --class-path 'libs/*' app.jar

# 2. Use of APIs deprecated for removal, checked against the JDK 25 API
jdeprscan --release 25 --for-removal --class-path 'libs/*' app.jar

# 3. Class-file versions in the artefact (61 = 17; anything else is a surprise)
#    prints the major version (hex) of the first class in each JAR: 003d = 61 (JDK 17), 0041 = 65 (21), 0045 = 69 (25)
for j in libs/*.jar; do unzip -p "$j" '*.class' 2>/dev/null | head -c 8 | xxd -s 6 -l 2 -p | sed "s|^|$j |"; done | sort -k2

# 4. Bytecode libraries and agents that must understand class-file version 69
./gradlew dependencies --configuration runtimeClasspath | grep -Ei 'asm|byte-buddy|javassist|cglib|jacoco|aspectj|lombok|mockito'
grep -rhoE '\-javaagent:[^ "]+' deploy/ helm/ | sort | uniq -c

# 5. JVM flags: does the production command line even start on 25?
docker run --rm jdk25-base java $PROD_JAVA_OPTS -version        # fails fast on removed flags, warns on obsolete ones
grep -rhoE '\-\-add-(opens|exports)[= ][^ "]+|-XX:[+-]?[A-Za-z]+' deploy/ helm/ | sort | uniq -c | sort -rn

# 6. Source patterns that static tools miss
grep -rnE 'setSecurityManager|finalize\(\)|Thread\.stop|VirtualMachine\.attach|new String\(.*getBytes\(\)|FileReader\(|Charset\.defaultCharset' --include=*.java .
```

What the output looks like when a hazard is real:

```
app.jar -> jdk.unsupported
   com.acme.cache.OffHeapStore   -> sun.misc.Unsafe      JDK internal API (jdk.unsupported)

class com/acme/legacy/Sandbox uses deprecated method java/lang/System::setSecurityManager(Ljava/lang/SecurityManager;)V (forRemoval=true)

OpenJDK 64-Bit Server VM warning: Ignoring option <ObsoleteFlag>; support was removed in <release>
Unrecognized VM option 'UseConcMarkSweepGC'
Error: Could not create the Java Virtual Machine.
```

Run-time rehearsal for the things that only warn today. In CI and on canaries, run with the future defaults so the warnings become failures you choose to see:

```
--sun-misc-unsafe-memory-access=deny     # Unsafe memory-access methods throw instead of warning
--illegal-native-access=deny             # native access only for modules listed in --enable-native-access
-XX:-EnableDynamicAgentLoading           # agents must be on the command line with -javaagent
--finalization=disabled                  # finalizers never run: finds code that relies on them
```

Programme-level diagnosis, i.e. how I know it is going wrong: a dashboard with, per service, the stage reached and date; per week, canary rollbacks tagged with cause; performance deltas against the JDK 17 baseline (CPU per request, p99, resident memory, GC pause and GC CPU); count of services blocked per shared dependency; count of exceptions granted and their expiry dates.

### Fix

The "fix" is the plan. Key mechanisms:

**1. Decouple the JDK that builds from the bytecode it produces.** Gradle toolchains (Maven: `maven.compiler.release` plus toolchains) let every repository build with JDK 25 while still emitting class-file version 61.

```groovy
// build.gradle: convention plugin applied to all services and libraries
java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }     // the compiler and the JVM that runs the tests
}
tasks.withType(JavaCompile).configureEach {
    options.release = 17                                           // API and bytecode level: stays 17 in step A
    options.compilerArgs += ['-Xlint:deprecation,removal', '-proc:full']   // keep annotation processing explicit
}
tasks.withType(Test).configureEach {
    jvmArgs '--sun-misc-unsafe-memory-access=deny', '--illegal-native-access=deny'   // rehearse future defaults
}
```

**2. CI matrix for libraries:** compile once for 17, test on both runtimes.

```yaml
# CI (fragment)
jobs:
  test:
    strategy:
      matrix: { runtime: [17, 25] }
    steps:
      - run: ./gradlew build -PtestRuntime=${{ matrix.runtime }}   # tests execute on the matrix JDK; bytecode stays 17
```

**3. Step A, run on 25:** the only change is the base image and the JVM option file. Rollback is redeploying the previous image tag.

```dockerfile
FROM registry.internal/jdk25-runtime:25.0.x        # pinned patch level; rebuilt for security updates
COPY build/libs/app.jar /app/app.jar
COPY jvm-options-25 /app/jvm.options               # golden options for 25: no obsolete flags, explicit GC, explicit agents
ENTRYPOINT ["java", "@/app/jvm.options", "-jar", "/app/app.jar"]
```

```
# /app/jvm.options (golden file for JDK 25)
-XX:MaxRAMPercentage=70
-XX:+UseG1GC                                   # state the collector explicitly; do not rely on ergonomics (J19)
-javaagent:/opt/agents/telemetry-agent.jar     # agents on the command line, not attached later
--enable-native-access=ALL-UNNAMED             # only for services that load native libraries; narrow when modular
-Xlog:gc*:file=/var/log/app/gc.log:time,uptime:filecount=5,filesize=20m
```

**4. Canary criteria**, automated, identical for every service: at 5% of traffic for at least one daily peak, JDK 25 pods versus JDK 17 pods of the same build: error rate not worse; p99 within +10%; CPU per request within +5%; resident memory within +10%; no new warning classes in stderr; then 25%, 100%.

**5. Step B, compile for 25:** change `options.release` to 25, remove workarounds, adopt features deliberately (and the AOT cache of J35, compact object headers of J21). Applications can do this as soon as they run on 25 everywhere. Libraries cannot until their last consumer has left 17.

**6. Governance.** A named owner per service, a deadline per wave, a weekly report, and a time-boxed exception process: an exception names the blocker, the owner and an expiry date, and its cost (extended support for the old runtime, security exposure) is charged to the owning organisation.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Run on 25 first, compile later | One variable per step; rollback by image tag; runtime gains early | Two passes over every service; new language features delayed | Default for services |
| Compile and run in one step | One pass | Failures are ambiguous (compiler, tools, runtime); rollback needs a rebuild | Small services with good tests, late in the programme |
| Libraries stay on `--release 17` during the programme | One artefact serves consumers on 17 and 25 | Libraries cannot use new APIs yet | Until the last consumer is off 17 |
| Multi-release JARs for libraries | Use new APIs on 25 while supporting 17 | Build and test complexity, two code paths | A few performance-critical libraries only |
| Jump 17 → 25 directly | One migration, two years of fixes at once | Larger behavioural delta per step | When the toolchain is ready; the usual choice |
| Stage through 21 | Smaller steps, earlier value | Two fleet-wide migrations | Only if a critical dependency supports 21 but not yet 25 |
| Central migration squad for the tail | Finishes unowned and stuck services | The central team inherits risk for systems it does not know | The last 10–15%, with a standard playbook |
| Permanent exceptions | No effort | Unpatched runtime, two toolchains for ever | Never permanent; time-boxed only |

### How the fix itself can fail

- **A diamond in shared libraries.** One library compiled for 25 too early breaks every consumer still on 17 with `UnsupportedClassVersionError`. Enforce the target level in the convention plugin and verify published artefacts' class-file version in CI.
- **The toolchain is the critical path.** If one build plugin, coverage tool or agent has no JDK 25-capable release, every service that uses it is blocked. Identify these in weeks 1–2, have alternatives (upgrade, replace, temporarily disable in the 25 job), and track "services blocked by X" as a first-class metric.
- **Canary passes, peak fails.** GC and JIT differences show at peak load and after days of uptime (code cache, Metaspace). Require one full peak in the canary and keep the performance comparison running for a week after full rollout.
- **Warnings ignored until they become errors.** Unsafe, native-access and agent-loading warnings are a schedule published in advance. If the programme treats them as noise, the *next* upgrade inherits them as outages. Rehearse with the strict flags now.
- **Flag drift.** Copying a JDK 17 option list forward keeps obsolete tuning that is wrong for the newer collector. Replace per-service flag lists with a reviewed golden file plus justified overrides.
- **Programme fatigue.** The last 20% takes as long as the first 80%. Front-load the hard services (pilot wave should include an ugly one), publish the burn-up weekly, and escalate missed wave dates at once, not at the end of the quarter.
- **Rollback rot.** Once a service compiles for 25, rollback to 17 means reverting code. Do not start step B for a service until step A has been stable for an agreed period.

### Follow-ups

**1.** Six categories, each with a static or build-time detector. (a) Bytecode and build tooling that reads class files: bytecode manipulation libraries, coverage, static analysis, annotation processors, mocking; found by dependency inventory against each tool's supported class-file version. (b) JDK-internal access: `sun.misc.Unsafe`, deep reflection behind `--add-opens`; found with `jdeps --jdk-internals` and by grepping deployment descriptors for `--add-opens`. (c) Removed or disabled APIs and features: Security Manager, `Thread.stop`, anything flagged `forRemoval`; found with `jdeprscan --for-removal --release 25` and a `--release 25` trial compile. (d) Agents and native code: runtime-attached agents, JNI libraries; found by inventory of `-javaagent`, Attach API use and native libraries, and by running with dynamic loading and illegal native access denied. (e) JVM options: removed flags stop the JVM at start-up, obsolete ones are ignored with a warning; found by starting `java <production options> -version` on 25 in CI. (f) Behavioural defaults: charset, locale data, GC, TLS; not statically detectable in general, so found with targeted tests and canaries. Automated refactoring tools (for example OpenRewrite migration recipes) fix a good share of (b) and (c) mechanically; verify the recipe set you use.

**2.** Bottom-up by what must exist first, with the *bytecode target* moving last. Build platform first: build tool and wrapper versions, compiler and test plugins, coverage and static analysis, annotation processors, container base images, CI runners with both JDKs. Then agents and platform libraries that every service loads. Then the 40 shared libraries: make each one pass its tests on 17 and on 25 while still compiled for 17, starting with the leaves of the dependency graph and the ones that use internals. Then services, in risk-ordered waves: a pilot of five that deliberately includes one hard case, then low-criticality services, then the bulk, then the most critical ones once the playbook has absorbed the surprises, with the unowned tail in parallel. Only after all consumers run on 25 do libraries raise their target to 25. The ordering principle: nothing is asked to move before the things it depends on are proven, and nothing publishes newer bytecode than its oldest consumer can load.

**3.** "Run on 25" means the same JAR, compiled to class-file version 61 against the JDK 17 API, executed by a JDK 25 runtime. "Compile on 25" has two parts: using the JDK 25 compiler (which the toolchain setting does, safely, with `--release 17`), and *targeting* 25, which emits version 69 class files and allows new APIs. Separating them matters for four reasons. Attribution: a failure after step A is a runtime-behaviour problem; a failure after step B is a tooling or source problem. Reversibility: step A rolls back by redeploying the old image; after step B the artefact cannot run on 17 at all. Blast radius: version 69 class files break every tool that parses bytecode, and a library published at 69 breaks every consumer on an older runtime. Value: most of the benefit (GC, JIT, container awareness, security fixes) arrives with the runtime, so the fleet gains early while source migration proceeds at each team's pace.

**4.** The ones that depend on environment, data or load. Default charset: since JDK 18, APIs that used the platform default use UTF-8; code that reads or writes files, sockets or `String.getBytes()` without a charset behaves differently where the container locale was not UTF-8, and unit tests on developer machines never see it; `-Dfile.encoding=COMPAT` is the temporary escape hatch. Garbage collection: ZGC is generational only from JDK 24 (the non-generational flag is ignored), ergonomics and heuristics changed in every collector, so pause, CPU and footprint profiles shift under production load (J19). JVM flags: test suites do not run with production options, so removed flags surface at deployment. Integrity warnings: new stderr lines for agents, Unsafe and native access can break log parsers and alerting rules. Security defaults: disabled algorithms and protocol changes show up only against legacy partners' endpoints. Locale data: formatting and parsing of dates, numbers and currency strings changed with locale-data updates, which matters when strings cross system boundaries or are compared with stored values. Finalization: still enabled by default in 25 but deprecated for removal; resource release that depends on it should be flushed out with `--finalization=disabled`. Performance: JIT, intrinsics and reflection implementation changes move hot spots, code-cache and Metaspace usage. Rare code paths: a `System.setSecurityManager` call in a seldom-used sandbox or plugin path throws only when that path runs. All of these argue for a canary through a real peak with baselines, not for more unit tests.

**5.** Thirty services with no active owner are an organisational finding, so the first step is to surface it: publish the list in week 2 and give each service to the leader of the organisation whose cost centre runs it; "no owner" is not accepted as a state. Then triage. Decommission: check traffic and callers; a meaningful fraction of unowned services turns out to be unused, and deleting them is the cheapest migration. Auto-migrate: for low-risk services the paved path does the work (bot pull request, automated canary, automatic rollback), with the central squad as the approver and the golden signals as the acceptance test. Squad-migrate: the central team handles the remainder with the standard playbook, on a best-effort basis that is stated openly, since nobody can validate business behaviour. Time-boxed exception: where a service cannot move (unsupported vendor component), isolate it on a supported, patched old-runtime image with an expiry date, a named executive sponsor and the support cost charged back. What I would not do is silently adopt them into the platform team, or leave them on an unpatched JDK 17 image indefinitely; both convert a visible problem into a hidden one.

### What a weak answer misses

- Ordering by dependency: toolchain and agents first, libraries tested on both, services last, bytecode target raised only after consumers move.
- The run-before-compile split and why it gives attribution and cheap rollback.
- Static detection per breakage category (`jdeps`, `jdeprscan`, class-file version scans, flag linting) instead of "run the tests".
- Runtime changes that tests cannot see: default charset, collector behaviour, flags, integrity warnings, crypto and locale defaults.
- Rehearsing future defaults (deny modes) so today's warnings do not become the next upgrade's outages.
- Treating it as a programme: owners, waves, leading indicators, exception policy, the unowned tail, and a paved path for the next release.

Related: J10 (preview APIs across releases), J04 (virtual-thread behaviour changes by release), J19 (collector defaults and rollout), J21 (compact object headers on 25), J35 (AOT cache on 25), J37 and J36 (code cache and Metaspace baselines), J39 (performance comparison method), J16 (memory budget after the upgrade).

---
