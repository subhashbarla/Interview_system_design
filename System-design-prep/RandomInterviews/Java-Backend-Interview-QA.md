# Java / Spring Boot Backend Interview Q&A (with production-grade code)

Consolidated from several real interview question sets. Duplicates (HashMap, volatile, @Transactional, etc.) are merged into one answer. Each answer gives the **short answer first**, then **why**, then **code you could ship**.

## Table of Contents
1. [Core Java & Collections](#1-core-java--collections)
2. [Concurrency & Multithreading](#2-concurrency--multithreading)
3. [JVM, Memory & GC](#3-jvm-memory--gc)
4. [Spring / Spring Boot](#4-spring--spring-boot)
5. [JPA, SQL & Databases](#5-jpa-sql--databases)
6. [Microservices, Kafka, Redis, Kubernetes](#6-microservices-kafka-redis-kubernetes)
7. [Security](#7-security)
8. [Production Debugging Scenarios](#8-production-debugging-scenarios)
9. [Coding Problems](#9-coding-problems)
10. [Spring Boot Internals Deep Dive (30 Qs)](#10-spring-boot-internals-deep-dive)
11. [Cheat Sheet](#11-one-line-cheat-sheet)

---

# 1. Core Java & Collections

## 1.1 How does HashMap work internally? What happens when two keys have the same hashCode()?

**Answer**
- Backing structure: `Node<K,V>[] table` (default capacity 16, load factor 0.75).
- `put(k, v)`:
  1. `hash = h ^ (h >>> 16)` where `h = k.hashCode()` (spreads high bits into low bits).
  2. `index = (n - 1) & hash` (n is always a power of two).
  3. Empty bucket -> place node. Otherwise walk the bucket: if `hash` equal **and** (`==` or `equals`) -> overwrite value; else append.
- **Collision** (same bucket, or even same hashCode): entries are chained in a linked list. Since Java 8, when a bucket reaches **8** nodes **and** table capacity >= **64**, the list is **treeified** into a red-black tree (O(n) -> O(log n)). Below 6 nodes on resize it reverts to a list. If capacity < 64 it resizes instead of treeifying.
- **Resize**: when `size > capacity * 0.75`, table doubles, nodes are split into "low" and "high" lists (no rehash needed - one bit of the hash decides).
- Same hashCode but not `equals` -> both kept in the same bucket as distinct entries.
- Contract: equal objects **must** have equal hashCodes. Keys should be immutable; mutating a key after insertion makes it unfindable.

**Production: 1 million entries and performance is degrading - why / what to do?**
- Frequent resizes (rehash + allocation spikes) -> pre-size: `new HashMap<>(expected / 0.75f + 1)`.
- Poor `hashCode()` (e.g., constant or low-entropy) -> long chains / trees; use `Objects.hash` or a good hash; check bucket distribution.
- Memory/GC pressure: each entry is a Node (~32-48 bytes) + boxed key/values -> use primitive collections (Eclipse Collections, fastutil), or `Long2ObjectOpenHashMap`.
- Concurrent use of a plain `HashMap` -> corruption/infinite loops (Java 7) -> `ConcurrentHashMap`.
- Mutable keys, `equals` that is slow (long Strings, deep objects).
- HashDoS: attacker-supplied keys with colliding hashes -> treeification helps but keys must be `Comparable` to be efficient.

```java
// Pre-sizing to avoid rehash
static <K, V> Map<K, V> presized(int expected) {
    return new HashMap<>((int) (expected / 0.75f) + 1);
}

// A correct, immutable key
public record CustomerKey(String tenantId, long customerId) {} // equals/hashCode generated
```

## 1.2 HashMap vs ConcurrentHashMap. Why no null keys/values in ConcurrentHashMap?

| | HashMap | ConcurrentHashMap |
|---|---|---|
| Thread-safe | No | Yes |
| null key/value | 1 null key, many null values | **None** |
| Locking (Java 8+) | - | CAS for empty bucket insert; `synchronized` on the **bucket head node** otherwise; reads are lock-free (volatile reads) |
| Iterators | fail-fast (CME) | weakly consistent (never throw CME) |
| `size()` | exact | approximation under concurrency (`LongAdder`-style `CounterCell`s) |

**Why no nulls?** In a concurrent map, `map.get(k) == null` is ambiguous: "absent" or "mapped to null"? In a single-threaded `HashMap` you can disambiguate with `containsKey`, but in a concurrent one another thread can change the map between `get` and `containsKey` (a race). Disallowing nulls removes the ambiguity, and makes `putIfAbsent`/`computeIfAbsent` semantics sound.

```java
ConcurrentHashMap<String, LongAdder> hits = new ConcurrentHashMap<>();

void record(String endpoint) {
    // atomic per-key; no external locking
    hits.computeIfAbsent(endpoint, k -> new LongAdder()).increment();
}
```
> Gotcha: `computeIfAbsent` mapping function must be short and must not modify the same map (can deadlock / throw `IllegalStateException`).

## 1.3 String immutability - why?
- String pool safety (interned strings shared), cached `hashCode` (great as map keys), thread safety for free, security (class names, file paths, DB URLs can't be mutated after validation), enables compile-time constant optimizations.
- Implemented via `private final byte[] value` + no mutators; class is `final`.
- Use `StringBuilder` in loops (not thread safe) / `StringBuffer` (synchronized).

## 1.4 ArrayList vs LinkedList
| | ArrayList | LinkedList |
|---|---|---|
| Structure | resizable array (grows ~1.5x) | doubly-linked nodes |
| get(i) | O(1) | O(n) |
| add at end | amortized O(1) | O(1) |
| insert/remove middle | O(n) shift (but fast `arraycopy`) | O(1) *after* you hold the node, finding it is O(n) |
| Memory | compact, cache-friendly | 24+ bytes overhead per node |

In practice **ArrayList wins almost always** (CPU cache locality). Use `ArrayDeque` for queues/stacks instead of LinkedList.

## 1.5 JVM vs JRE vs JDK
- **JVM**: executes bytecode (class loader, interpreter + JIT, GC, runtime data areas).
- **JRE**: JVM + core libraries (`java.base`, etc.).
- **JDK**: JRE + dev tools (`javac`, `jar`, `jlink`, `jcmd`, `jstack`, `jfr`). Since Java 11 no separate JRE is shipped; use `jlink` for custom runtimes.

## 1.6 Throwable, Error, Exception. Where does OutOfMemoryError sit? Checked vs unchecked?

```
Throwable
 ├── Error                    (unchecked, JVM-level; usually don't catch)
 │    ├── VirtualMachineError
 │    │     ├── OutOfMemoryError     <-- here
 │    │     └── StackOverflowError
 │    ├── LinkageError / NoClassDefFoundError
 │    └── AssertionError
 └── Exception
      ├── (checked)  IOException, SQLException, TimeoutException ...
      └── RuntimeException (unchecked)
            NullPointerException, IllegalArgumentException, IllegalStateException ...
```
- **Checked**: compiler forces catch/declare; for recoverable conditions callers can handle.
- **Unchecked**: programming errors / unrecoverable in context. Spring prefers unchecked (e.g., `DataAccessException`).
- OOM *can* be caught but state is unreliable: prefer `-XX:+HeapDumpOnOutOfMemoryError -XX:+ExitOnOutOfMemoryError` and let the orchestrator restart the pod.

## 1.7 try-catch-finally flow; try-with-resources when body AND close() throw
- `finally` runs after try/catch **always** (except `System.exit`, JVM crash, infinite loop/thread killed). A `return` in `finally` **overrides** returns/exceptions - never do that.
- **try-with-resources**: resources closed in **reverse** order of declaration. If the body throws and `close()` also throws, the **body's exception propagates** and the close exception is attached via `addSuppressed` (read with `getSuppressed()`). If only `close()` throws, that one propagates.

```java
static class Res implements AutoCloseable {
    public void close() { throw new IllegalStateException("close failed"); }
}

try (Res r = new Res()) {
    throw new RuntimeException("body failed");
} catch (Exception e) {
    System.out.println(e.getMessage());                      // body failed
    System.out.println(e.getSuppressed()[0].getMessage());   // close failed
}
```

## 1.8 Define an immutable class (one field is a List)

Rules: `final` class, `private final` fields, no setters, **defensive copy in and out**, immutable elements (or copy them).

```java
public final class Order {
    private final String id;
    private final List<LineItem> items;      // LineItem must itself be immutable

    public Order(String id, List<LineItem> items) {
        this.id = Objects.requireNonNull(id);
        this.items = List.copyOf(items);     // defensive copy; unmodifiable; rejects nulls
    }

    public String id() { return id; }
    public List<LineItem> items() { return items; }   // already unmodifiable, safe to expose

    public Order withItem(LineItem item) {            // "wither" returns a new instance
        var copy = new ArrayList<>(items);
        copy.add(item);
        return new Order(id, copy);
    }
}

public record LineItem(String sku, int qty) {}

// Java 16+ record version - note records are only *shallowly* immutable:
public record OrderRec(String id, List<LineItem> items) {
    public OrderRec { items = List.copyOf(items); }   // compact constructor does the copy
}
```
Benefits: thread-safe without locks, safe as map key, cacheable.

## 1.9 Stream.toList() then list.add() throws - why?
`Stream.toList()` (Java 16) returns an **unmodifiable** list (`ImmutableCollections.ListN`) -> `UnsupportedOperationException` on `add/remove/set`. `Collectors.toList()` returns an `ArrayList` (modifiable, not guaranteed by spec). `toList()` also permits nulls, unlike `List.of`.
```java
var mutable = stream.collect(Collectors.toCollection(ArrayList::new)); // when you need to mutate
```

## 1.10 Two Long IDs are `==` in tests, not in production - why?
`Long.valueOf` caches **-128..127**. Test IDs (1, 2, 3) hit the cache -> same reference -> `==` true. Production IDs (e.g. 100000) are new objects -> `==` false. **Always** use `.equals()` / `Objects.equals` / unbox to `long`.
```java
Long a = 127L, b = 127L;  System.out.println(a == b);   // true
Long c = 128L, d = 128L;  System.out.println(c == d);   // false
System.out.println(c.equals(d));                         // true
```

## 1.11 Shared static `SimpleDateFormat` returns wrong dates under load
`SimpleDateFormat` keeps mutable internal state (`Calendar`) -> not thread-safe -> corrupted parses/format. Fix: `java.time.format.DateTimeFormatter` (immutable, thread-safe).
```java
private static final DateTimeFormatter FMT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC);
String s = FMT.format(Instant.now());
```
(Legacy fix: `ThreadLocal<SimpleDateFormat>` - but remember to `remove()` in pooled threads.)

## 1.12 `list.remove()` in for-each throws ConcurrentModificationException on a single thread
For-each uses an `Iterator`. `ArrayList` tracks `modCount`; `list.remove()` bumps it but the iterator's `expectedModCount` is stale -> next `next()` throws CME (fail-fast, best effort). Fixes:
```java
list.removeIf(x -> x.isExpired());            // best
for (Iterator<X> it = list.iterator(); it.hasNext();) {
    if (it.next().isExpired()) it.remove();   // iterator's own remove
}
```
(Quirk: removing the **second to last** element doesn't throw because `hasNext()` returns false.)

## 1.13 Optional: `orElse()` vs `orElseGet()`
- `orElse(T other)` -> argument is **eagerly evaluated** always.
- `orElseGet(Supplier)` -> evaluated **only if empty**. Use for anything expensive (DB call, object creation, side effects).
- `orElseThrow(() -> new NotFoundException(...))` for required values.
```java
User u = repo.findById(id)
        .orElseGet(() -> repo.save(User.guest()));      // save only when missing
// BAD: .orElse(repo.save(User.guest()))  -> inserts a guest EVERY time
```
Don't use Optional for fields, method params, or collections (return empty collection).

## 1.14 Memory management: Strong, Soft, Weak (and Phantom) references
| Type | GC'd when | Use |
|---|---|---|
| Strong (`Object o = new ...`) | never while reachable | default |
| `SoftReference` | memory pressure (before OOM) | memory-sensitive caches |
| `WeakReference` | next GC if only weakly reachable | `WeakHashMap`, canonicalizing maps, listeners, ThreadLocal keys |
| `PhantomReference` | after finalization; `get()` always null | post-mortem cleanup, `Cleaner` |

```java
Map<Key, Value> cache = new WeakHashMap<>(); // entry vanishes when Key is no longer strongly referenced

SoftReference<byte[]> ref = new SoftReference<>(loadBigImage());
byte[] img = ref.get();                   // may be null -> reload
if (img == null) { img = loadBigImage(); }
```
Prefer Caffeine (size/time based eviction) over Soft refs in production.

## 1.15 When is an object eligible for GC?
When it is **unreachable from any GC root** (thread stacks/locals, static fields, JNI refs, active threads, class loaders). Circular references among unreachable objects are still collected (tracing GC, not ref-counting). Nulling a local rarely matters (JIT liveness analysis). `finalize()` is deprecated - use `Cleaner`/try-with-resources.

## 1.16 Java 11 and 17 key features
**Java 11 (LTS)**: `var` in lambda params, `String` methods (`isBlank`, `strip`, `lines`, `repeat`), `Files.readString/writeString`, standard **HttpClient** (HTTP/2, async), single-file `java Foo.java`, `Collection.toArray(IntFunction)`, `Predicate.not`, Epsilon/ZGC (experimental).

**Java 17 (LTS)**: 
- **Records** (16): immutable data carrier, auto `equals/hashCode/toString`, compact constructors.
- **Sealed classes** (17): restrict the hierarchy -> exhaustive handling.
- **Pattern matching `instanceof`** (16), **text blocks** (15), **switch expressions** (14), helpful NPE messages, strong encapsulation of JDK internals, `RandomGenerator`, new macOS renderer; ZGC/Shenandoah production-ready.

```java
public sealed interface PaymentResult permits Approved, Declined, Pending {}
public record Approved(String txnId, BigDecimal amount) implements PaymentResult {}
public record Declined(String reason) implements PaymentResult {}
public record Pending(String ref) implements PaymentResult {}

static String describe(PaymentResult r) {
    if (r instanceof Approved a) return "OK " + a.txnId();       // pattern instanceof
    if (r instanceof Declined d) return "NO " + d.reason();
    return "WAIT";
}
// Java 21: exhaustive pattern switch - compiler errors if a permitted type is missing
// return switch (r) { case Approved a -> ...; case Declined d -> ...; case Pending p -> ...; };
```

## 1.17 Runnable vs Callable
| | Runnable | Callable<V> |
|---|---|---|
| Method | `void run()` | `V call() throws Exception` |
| Result | none | via `Future<V>` |
| Checked exceptions | not allowed | allowed (wrapped in `ExecutionException`) |

```java
ExecutorService pool = Executors.newFixedThreadPool(4);
Future<Integer> f = pool.submit(() -> compute());   // Callable
int v = f.get(2, TimeUnit.SECONDS);                  // always use a timeout
```

## 1.18 Deadlock vs starvation vs livelock
- **Deadlock**: threads wait on each other forever (circular lock wait). Four conditions: mutual exclusion, hold-and-wait, no preemption, circular wait. Break one - usually **lock ordering** or `tryLock(timeout)`.
- **Starvation**: a thread never gets the resource (unfair locks, low priority, saturated pool).
- **Livelock**: threads keep reacting to each other and make no progress (two people stepping aside in a hallway); fix with randomized backoff.

## 1.19 Java 8 Streams - essentials
Lazy intermediate ops (`filter`, `map`, `flatMap`, `sorted`, `distinct`, `limit`) + one terminal op (`collect`, `reduce`, `forEach`, `findFirst`, `anyMatch`). Streams are single-use. Avoid side effects; parallel streams use the common ForkJoinPool - avoid for blocking IO.

```java
Map<String, DoubleSummaryStatistics> byDept = employees.stream()
    .filter(e -> e.active())
    .collect(Collectors.groupingBy(Employee::dept,
             Collectors.summarizingDouble(Employee::salary)));

Map<String, List<String>> namesByDept = employees.stream()
    .collect(Collectors.groupingBy(Employee::dept,
             Collectors.mapping(Employee::name, Collectors.toList())));
```

---

# 2. Concurrency & Multithreading

## 2.1 What is a thread pool? Why use it?
A reusable set of worker threads pulling tasks from a queue. Avoids per-task thread creation cost (~1MB stack, OS scheduling), bounds concurrency (protects CPU/DB), and gives lifecycle control (shutdown, rejection policies).

`ThreadPoolExecutor(core, max, keepAlive, unit, queue, threadFactory, rejectionHandler)` task submission order:
1. `< core` threads -> start a new thread.
2. else -> offer to **queue**.
3. queue full -> start threads up to **max**.
4. still full -> **RejectedExecutionHandler** (Abort default, CallerRuns, Discard, DiscardOldest).

```java
public final class Pools {
    public static ThreadPoolExecutor ioPool(String name) {
        var tf = new ThreadFactory() {
            private final AtomicInteger n = new AtomicInteger();
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, name + "-" + n.incrementAndGet());
                t.setDaemon(true);
                t.setUncaughtExceptionHandler((th, ex) -> log.error("Uncaught in {}", th.getName(), ex));
                return t;
            }
        };
        var pool = new ThreadPoolExecutor(
                16, 64, 60, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(500),               // BOUNDED queue
                tf,
                new ThreadPoolExecutor.CallerRunsPolicy());  // natural backpressure
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }
}
```
Sizing: CPU-bound ~ `cores + 1`; IO-bound ~ `cores * (1 + wait/compute)`. Avoid `Executors.newFixedThreadPool` / `newCachedThreadPool` in prod (unbounded queue / unbounded threads).

## 2.2 ThreadPoolExecutor core=10, max=50, **unbounded** queue. Traffic spikes 10x. How many threads run?
**10.** The queue never fills, so step 3 (grow to max) never happens. `maxPoolSize` is effectively ignored; tasks pile up in the queue -> latency explodes and memory grows -> OOM. Fix: bounded queue (`ArrayBlockingQueue`/`LinkedBlockingQueue(n)`) + rejection policy, or `SynchronousQueue` for cached-pool behavior.

## 2.3 Virtual threads - what are they, how do they differ from platform threads? (Java 21)
- **Platform thread**: 1:1 with an OS thread; ~1MB stack; thousands max; context switch by OS.
- **Virtual thread**: lightweight, scheduled by the JVM onto a small pool of **carrier threads** (ForkJoinPool). Stack lives on the heap and is mounted/unmounted. When it blocks on IO (`Socket`, `sleep`, `BlockingQueue`, `Lock`), it **unmounts** and the carrier runs another virtual thread. You can have **millions**.
- Great for **IO-bound, thread-per-request** code (simple blocking style, scalability of async). No benefit for CPU-bound work.
- Caveats: **pinning** (blocking inside `synchronized` on Java 21 pins the carrier -> use `ReentrantLock`; fixed in Java 24), don't pool them (create one per task), limit concurrency to downstream resources with `Semaphore` (DB pool still limits you), be careful with large `ThreadLocal`s.

```java
// Plain
Thread.ofVirtual().name("vt-", 0).start(() -> handle(request));

// Executor: one virtual thread per task
try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
    List<Future<Quote>> futures = suppliers.stream()
        .map(s -> exec.submit(() -> s.fetchQuote(req)))   // blocking HTTP calls are fine
        .toList();
    for (var f : futures) results.add(f.get());
}

// Spring Boot 3.2+: one property
// spring.threads.virtual.enabled=true   (Tomcat + @Async + schedulers use virtual threads)

// Protect a limited downstream with a semaphore
private final Semaphore dbPermits = new Semaphore(50);
Result call() throws InterruptedException {
    dbPermits.acquire();
    try { return dao.query(); } finally { dbPermits.release(); }
}
```

## 2.4 What is `volatile`?
Guarantees **visibility** (a write is immediately visible to subsequent reads by other threads) and **ordering** (happens-before; prevents reordering around the access via memory barriers). It does **not** guarantee atomicity of compound actions (`count++` = read-modify-write).

```java
class Worker implements Runnable {
    private volatile boolean running = true;     // without volatile, loop may never see the update
    public void run() { while (running) { doWork(); } }
    public void stop() { running = false; }
}
```
Good for: status flags, safe publication of immutable objects, DCL singleton.

## 2.5 volatile vs atomic vs synchronized

| | volatile | Atomic* (`AtomicInteger`, `LongAdder`) | synchronized / Lock |
|---|---|---|---|
| Visibility | yes | yes | yes |
| Atomic read-modify-write | **no** | yes (CAS, lock-free) | yes (mutual exclusion) |
| Blocking | no | no (spin/retry) | yes |
| Multi-variable invariants | no | no | **yes** |

```java
private volatile int a;           a++;                // RACE: lost updates
private final AtomicInteger b = new AtomicInteger();  b.incrementAndGet();   // correct
private final LongAdder hits = new LongAdder();       hits.increment();      // best under high contention

// CAS retry loop for conditional updates
int prev, next;
do { prev = b.get(); next = Math.min(prev + 1, MAX); } while (!b.compareAndSet(prev, next));
```

## 2.6 Two threads update the same variable - how to prevent race conditions?
Options (pick the lightest that covers the invariant): immutability / confinement (ThreadLocal, per-thread state) -> atomics -> `synchronized` / `ReentrantLock` / `ReadWriteLock` / `StampedLock` -> concurrent collections -> message passing (queues).

```java
class Account {
    private final ReentrantLock lock = new ReentrantLock();
    private BigDecimal balance = BigDecimal.ZERO;

    void deposit(BigDecimal amt) {
        lock.lock();
        try { balance = balance.add(amt); } finally { lock.unlock(); }
    }
}
```

## 2.7 Thread-safe Singleton - then break it with reflection

```java
// Best: initialization-on-demand holder (lazy, thread-safe, no sync cost)
public final class ConfigRegistry {
    private ConfigRegistry() {}
    private static class Holder { static final ConfigRegistry INSTANCE = new ConfigRegistry(); }
    public static ConfigRegistry getInstance() { return Holder.INSTANCE; }
}

// Double-checked locking (needs volatile)
public final class Singleton {
    private static volatile Singleton instance;
    private Singleton() {}
    public static Singleton getInstance() {
        Singleton local = instance;                 // 1 volatile read on fast path
        if (local == null) {
            synchronized (Singleton.class) {
                local = instance;
                if (local == null) instance = local = new Singleton();
            }
        }
        return local;
    }
}
```
**Why `volatile` in DCL?** `instance = new Singleton()` is 3 steps: allocate -> run constructor -> assign reference. Without `volatile`, the JIT/CPU may reorder to assign the reference **before** the constructor finishes; another thread sees non-null `instance` and uses a **partially constructed** object. `volatile` forbids that reorder (and gives safe publication).

**Break it with reflection**
```java
Constructor<Singleton> c = Singleton.class.getDeclaredConstructor();
c.setAccessible(true);
Singleton second = c.newInstance();       // a second instance!
System.out.println(second == Singleton.getInstance());   // false
```
Other breakers: serialization (fix with `readResolve()`), cloning (don't implement `Cloneable`), multiple class loaders.

**Defences**
```java
// 1) Guard in constructor
private Singleton() {
    if (instance != null) throw new IllegalStateException("Already initialized");
}
// 2) BEST: enum singleton - JVM forbids reflective enum instantiation, serialization-safe
public enum AppContext {
    INSTANCE;
    public void doSomething() {}
}
```
In Spring, just use a singleton-scoped bean - never hand-roll singletons.

## 2.8 What happens when a thread enters/exits a `synchronized` block?
- Compiles to `monitorenter` / `monitorexit` (methods use `ACC_SYNCHRONIZED`). Each object has a **monitor** tied to the **mark word** in its header.
- **Enter**: try to acquire the monitor (CAS on mark word). Uncontended -> fast path (lightweight lock; biased locking removed in JDK 15+). Contended -> spins briefly then inflates to a heavyweight **ObjectMonitor**, thread parks in the entry list. Acquire = **happens-before**: thread invalidates its cached values and re-reads from main memory.
- **Exit**: `monitorexit` always runs, even on exception (compiler generates a handler). Flushes writes to main memory (release barrier) and wakes a waiting thread. Reentrant: holds a recursion count.

## 2.9 `wait()` vs `sleep()` - where could each cause a deadlock?
| | `Object.wait()` | `Thread.sleep()` |
|---|---|---|
| Releases the monitor | **yes** | **no** |
| Must hold monitor | yes (else `IllegalMonitorStateException`) | no |
| Woken by | `notify/notifyAll`/timeout/interrupt | timeout/interrupt |
| Belongs to | Object | Thread |

- `sleep()` inside `synchronized` keeps the lock for the whole sleep -> other threads blocked (convoy / apparent deadlock, or real deadlock if the sleeper is waiting for something the blocked threads provide).
- `wait()` deadlocks (lost-wakeup/hang) if `notify` is called **before** `wait`, or if the condition isn't rechecked, or waiting on the wrong monitor while holding another lock (nested monitor problem). Always `while (!cond) wait();`.

```java
synchronized (lock) {
    while (!ready) lock.wait();   // loop guards against spurious wakeups
    consume();
}
// producer: synchronized (lock) { ready = true; lock.notifyAll(); }
```

## 2.10 Your code uses `synchronized` everywhere and the app is slow. What's wrong?
- Lock contention: coarse locks (method-level, on `this`/class) serialize all threads; throughput caps at single-thread speed.
- Holding locks during IO/DB/HTTP calls, or calling alien code under lock.
- Context switches/parking and (with virtual threads on JDK 21) **pinning**.
- Fix: narrow the critical section; use `ConcurrentHashMap`/`LongAdder`/`AtomicReference`; lock striping; `ReadWriteLock`/`StampedLock` for read-heavy; immutability; copy-on-write; per-thread state; move IO out of the lock. **Measure first**: JFR "Java Monitor Blocked" events, async-profiler `-e lock`, thread dumps showing many `BLOCKED`.

## 2.11 ThreadLocal causing a memory leak - how?
In pooled threads (Tomcat, executor), threads **never die**, so their `ThreadLocalMap` lives forever. The map's **key** is weak (the ThreadLocal), but the **value** is a strong reference. If the ThreadLocal is dropped (or you just forget `remove()`), the stale entry's value stays reachable from the thread -> leak (worse with large values or classloader references causing **ClassLoader leaks on redeploy**).
```java
private static final ThreadLocal<UserContext> CTX = new ThreadLocal<>();

public void doFilter(ServletRequest req, ServletResponse res, FilterChain chain) throws IOException, ServletException {
    CTX.set(buildContext(req));
    try { chain.doFilter(req, res); }
    finally { CTX.remove(); }              // MANDATORY
}
```
Java 21+: prefer `ScopedValue` (preview) for request context; with virtual threads, millions of ThreadLocals = heavy.

## 2.12 A multithreaded batch job is deadlocked. How do you find it? (Concurrent transfers A->B and B->A hang)
1. Capture dumps: `jcmd <pid> Thread.print` (or `jstack -l <pid>`, `kill -3`). Take 2-3 dumps ~5s apart; if the same threads remain stuck, it's real.
2. The JVM **detects monitor and `java.util.concurrent` lock cycles** and prints at the bottom:
```
Found one Java-level deadlock:
"transfer-1": waiting to lock monitor 0x...(Account@A), which is held by "transfer-2"
"transfer-2": waiting to lock monitor 0x...(Account@B), which is held by "transfer-1"
```
Look at `- waiting to lock <0x..>` and `- locked <0x..>` lines for the cycle. Programmatic: `ThreadMXBean.findDeadlockedThreads()`.
3. Conclusive proof = a cycle: T1 holds A, wants B; T2 holds B, wants A.
4. If no cycle but threads are `WAITING` on a DB: it's a **DB lock** deadlock/pool starvation - check `pg_locks`/`SHOW ENGINE INNODB STATUS`, and connection-pool wait.

**Fix: global lock ordering**
```java
void transfer(Account from, Account to, BigDecimal amt) {
    Account first  = from.id() < to.id() ? from : to;
    Account second = first == from ? to : from;
    synchronized (first) {
        synchronized (second) {
            from.debit(amt); to.credit(amt);
        }
    }
}

// Or timeout-based, no permanent hang
if (a.lock.tryLock(100, MILLISECONDS)) {
    try {
        if (b.lock.tryLock(100, MILLISECONDS)) { try { move(); return; } finally { b.lock.unlock(); } }
    } finally { a.lock.unlock(); }
}
// retry with jittered backoff
```
Also add a watchdog:
```java
@Scheduled(fixedDelay = 30_000)
void deadlockWatchdog() {
    long[] ids = ManagementFactory.getThreadMXBean().findDeadlockedThreads();
    if (ids != null) alert(ManagementFactory.getThreadMXBean().getThreadInfo(ids, true, true));
}
```

## 2.13 Concurrency control in Java - and now across three servers
**Single JVM**: `synchronized`, `ReentrantLock`, atomics, `Semaphore`, `CountDownLatch`, `ConcurrentHashMap`, `BlockingQueue`.
**Across servers** JVM locks are useless. Options, in order of preference:
1. **Database**: optimistic locking (`@Version`), pessimistic (`SELECT ... FOR UPDATE`), atomic conditional `UPDATE ... WHERE stock > 0`, unique constraints.
2. **Distributed lock**: Redis (Redisson `RLock`, or `SET key val NX PX`) / ZooKeeper / etcd. Always use TTL + fencing token; Redis locks aren't safe under GC pauses/clock skew without fencing.
3. **Partition ownership**: Kafka key partitioning / single-writer per key -> no lock needed.
4. **Scheduler**: ShedLock for `@Scheduled` jobs.

```java
// Redisson distributed lock
public void settle(String accountId) throws InterruptedException {
    RLock lock = redisson.getLock("lock:settle:" + accountId);
    if (!lock.tryLock(2, 30, TimeUnit.SECONDS)) {   // wait 2s, lease 30s (auto-release)
        throw new ConflictException("Settlement in progress");
    }
    try { doSettle(accountId); }
    finally { if (lock.isHeldByCurrentThread()) lock.unlock(); }
}

// ShedLock: only one node runs the job
@Scheduled(cron = "0 0 * * * *")
@SchedulerLock(name = "hourlyReport", lockAtMostFor = "50m", lockAtLeastFor = "5m")
public void hourlyReport() { ... }
```

## 2.14 `CompletableFuture.runAsync()` vs `supplyAsync()`; which threads run without an executor?
- `runAsync(Runnable)` -> `CompletableFuture<Void>` (no result). `supplyAsync(Supplier<U>)` -> `CompletableFuture<U>`.
- Without an explicit executor both use **`ForkJoinPool.commonPool()`** (daemon threads, parallelism = cores-1). If `commonPool` parallelism is < 2 (1-CPU container), a **new thread per task** is created. Blocking IO there starves the common pool (also used by parallel streams) -> **always pass your own executor** for IO.

```java
ExecutorService io = Pools.ioPool("catalog");

CompletableFuture<Price> price = CompletableFuture.supplyAsync(() -> pricing.get(id), io);
CompletableFuture<Stock> stock = CompletableFuture.supplyAsync(() -> inventory.get(id), io);

ProductView view = price.thenCombine(stock, ProductView::new)
        .orTimeout(800, TimeUnit.MILLISECONDS)                 // Java 9+
        .exceptionally(ex -> ProductView.degraded(id))
        .join();

CompletableFuture<Void> audit = CompletableFuture.runAsync(() -> auditLog.write(id), io);
```

## 2.15 Race condition basics - producer/consumer with BlockingQueue
```java
BlockingQueue<Job> q = new ArrayBlockingQueue<>(1000);
// producer
q.put(job);                       // blocks when full -> backpressure
// consumer
while (!Thread.currentThread().isInterrupted()) {
    Job j = q.take();
    process(j);
}
```

---

# 3. JVM, Memory & GC

## 3.1 Garbage collection in Java - overview
- Generational heap: **Young** (Eden + 2 Survivor) -> **Old**; Metaspace (class metadata, native memory).
- Mark (from GC roots) -> sweep/compact/copy.
- Collectors: **Serial**, **Parallel** (throughput), **G1** (default since 9; region-based, pause target `-XX:MaxGCPauseMillis`), **ZGC** (concurrent, sub-ms pauses, multi-TB heaps; generational in 21), **Shenandoah**.

## 3.2 App ran fine for 30 days, then OutOfMemoryError. No code changes. What happened?
A **slow leak** or **growth trigger**: unbounded cache/map, ThreadLocal in pooled threads, listener/`static` collections never cleared, session accumulation, unclosed resources (streams, `HttpClient`, JDBC `ResultSet`), classloader leak, growing queue (consumer slower than producer), data growth (a table crossed a threshold so `findAll` now loads everything), direct buffers/Metaspace, container memory limit vs `-Xmx`.
**Diagnose**
```bash
jcmd <pid> GC.heap_info
jcmd <pid> GC.class_histogram | head -30       # who is growing?
jcmd <pid> GC.heap_dump /tmp/heap.hprof        # analyze in Eclipse MAT -> "Leak Suspects", dominator tree
# Run with: -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps -XX:+ExitOnOutOfMemoryError
# Track old-gen after full GC trend (sawtooth that creeps up = leak). Check -XX:NativeMemoryTracking=summary for off-heap.
```
Check `OutOfMemoryError` message: `Java heap space`, `Metaspace`, `unable to create native thread`, `Direct buffer memory`, `GC overhead limit exceeded`.

## 3.3 GC runs every 30s and pauses for 2s. How to fix?
1. Enable GC logs: `-Xlog:gc*:file=gc.log:time,uptime` and read with GCViewer/GCeasy. Identify: young vs mixed vs **Full GC**, cause (allocation failure, metaspace, humongous alloc), promotion rate.
2. Fixes: reduce allocation rate/object churn (profile with JFR/async-profiler alloc), right-size heap (`-Xms=-Xmx`), tune G1 (`MaxGCPauseMillis=200`, `G1HeapRegionSize` for humongous objects, `InitiatingHeapOccupancyPercent`), avoid large arrays / `String.intern` abuse, fix leaks that force Full GCs, or move to **ZGC/Shenandoah** (`-XX:+UseZGC -XX:+ZGenerational`) for latency.
3. Check container: heap sized on % of limit (`-XX:MaxRAMPercentage=70`), no swapping, enough CPU for concurrent GC threads.

## 3.4 G1GC vs ZGC in production
- **G1**: balanced throughput/latency, heaps up to ~tens of GB, pauses 10s-100s of ms, lowest memory/CPU overhead -> **default choice** for typical services and batch.
- **ZGC**: pauses < 1ms independent of heap size; for latency-critical APIs, large heaps (100GB-TB); costs ~10-20% extra CPU/memory, slightly lower raw throughput. Choose it when p99 is violated by G1 pauses.
- Batch/throughput-only -> Parallel GC.

## 3.5 Batch ran in 15 minutes, now 45. Investigate.
Method: **what changed?** (data volume, code, config, infra, dependencies) then **measure**.
1. Compare metrics for the two periods: CPU, GC, DB time, thread states, IO wait.
2. Profile: JFR / async-profiler flame graph; thread dumps (are workers `RUNNABLE`, `BLOCKED`, or waiting on the pool/DB?).
3. DB: slow query log, `EXPLAIN` (stats stale? index dropped? plan flipped), table bloat, lock waits, connection pool saturation, N+1 queries.
4. GC: more Full GCs due to bigger heap occupancy.
5. External: slower downstream API, network, throttling, disk fill, noisy neighbor, reduced thread pool/CPU limit (cgroups throttling).
6. Data skew: a few huge items dominate; unbatched writes; growing in-memory structure -> O(n^2).

```java
// Instrument the pipeline so the next time you KNOW where the time goes
Timer.Sample s = Timer.start(registry);
try { processChunk(chunk); }
finally { s.stop(registry.timer("batch.chunk.duration", "step", "enrich")); }
```

## 3.6 Code review: batch migration using a cached map, a thread pool, and Kafka. Issues?
- **Cache**: unbounded `HashMap` (leak, not thread-safe) -> Caffeine with `maximumSize` + TTL; cache stampede -> `computeIfAbsent`/`LoadingCache`; stale data.
- **Thread pool**: unbounded queue / `newFixedThreadPool`, no rejection policy, swallowed exceptions in `execute()`, no `shutdown`/`awaitTermination`, shared pool with blocking IO, thread-unsafe shared state.
- **Kafka**: auto-commit offsets before processing (loss), no idempotency (dups on retry), no `acks=all` / `enable.idempotence=true`, ignoring `send()` callback failures, no DLQ/poison-pill handling, `max.poll.interval.ms` exceeded by slow batch -> rebalance storm, processing on pool threads while committing on poll thread (ordering), no backpressure (`pause()/resume()`), ordering lost with multiple threads per partition.
- **Migration**: not restartable/resumable (no checkpoint), no throttling to protect DB, no dry-run/reconciliation counts, one giant transaction, no metrics/logging/trace IDs.

---

# 4. Spring / Spring Boot

## 4.1 `@Controller` vs `@RestController`
- `@Controller`: returns a **view name** resolved by a ViewResolver (Thymeleaf/JSP). To return JSON, add `@ResponseBody` per method.
- `@RestController` = `@Controller` + `@ResponseBody` on every method -> return values are serialized (Jackson) straight into the response body.

```java
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
class OrderController {
    private final OrderService service;

    @GetMapping("/{id}")
    public ResponseEntity<OrderDto> get(@PathVariable UUID id) {
        return ResponseEntity.ok(service.find(id));
    }

    @PostMapping
    public ResponseEntity<OrderDto> create(@Valid @RequestBody CreateOrderRequest req,
                                           @RequestHeader("Idempotency-Key") String key,
                                           UriComponentsBuilder uri) {
        OrderDto dto = service.create(req, key);
        return ResponseEntity.created(uri.path("/api/v1/orders/{id}").build(dto.id())).body(dto);
    }
}

@Controller
class PageController { @GetMapping("/home") String home(Model m) { return "home"; } } // view
```

## 4.2 Interceptor vs Filter
| | Servlet **Filter** | Spring MVC **HandlerInterceptor** |
|---|---|---|
| Layer | Servlet container (before `DispatcherServlet`) | Spring MVC (after DispatcherServlet picks handler) |
| Can wrap request/response | **Yes** (`HttpServletRequestWrapper`), modify body | Limited |
| Knows handler/controller method | No | **Yes** (`HandlerMethod`) |
| Hooks | `doFilter` | `preHandle`, `postHandle`, `afterCompletion` |
| Typical use | security (Spring Security is a filter chain), CORS, logging/MDC, compression, rate limiting | auth checks per controller annotation, audit, timing, locale |
| Applies to non-Spring requests (static) | yes | only MVC handlers |

Order: Filters -> DispatcherServlet -> Interceptor.preHandle -> Controller -> postHandle -> view -> afterCompletion -> Filters (return).

```java
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class CorrelationIdFilter extends OncePerRequestFilter {
    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String id = Optional.ofNullable(req.getHeader("X-Correlation-Id")).orElse(UUID.randomUUID().toString());
        MDC.put("correlationId", id);
        res.setHeader("X-Correlation-Id", id);
        try { chain.doFilter(req, res); } finally { MDC.clear(); }
    }
}

@Component
public class AuditInterceptor implements HandlerInterceptor {
    public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
        req.setAttribute("start", System.nanoTime());
        return true;                           // false stops the chain
    }
    public void afterCompletion(HttpServletRequest req, HttpServletResponse res, Object h, Exception ex) {
        long ms = (System.nanoTime() - (long) req.getAttribute("start")) / 1_000_000;
        log.info("{} {} -> {} in {}ms", req.getMethod(), req.getRequestURI(), res.getStatus(), ms);
    }
}

@Configuration
class WebConfig implements WebMvcConfigurer {
    @Autowired AuditInterceptor audit;
    public void addInterceptors(InterceptorRegistry r) { r.addInterceptor(audit).addPathPatterns("/api/**"); }
}
```

## 4.3 What happens when a Spring Boot application starts?
`SpringApplication.run(App.class, args)`:
1. Create `SpringApplication`; deduce app type (servlet/reactive/none); load `ApplicationContextInitializer`s & `ApplicationListener`s from `META-INF/spring.factories` / `AutoConfiguration.imports`.
2. `run()`: start `SpringApplicationRunListeners` -> publish `ApplicationStartingEvent`.
3. Prepare **Environment** (properties, profiles, env vars, `application.yml`, config data) -> `ApplicationEnvironmentPreparedEvent`.
4. Print banner; create the `ApplicationContext` (e.g., `AnnotationConfigServletWebServerApplicationContext`).
5. **Prepare context**: register primary source, run initializers.
6. **`refresh()`**: component scan (`@ComponentScan`), process `@Configuration`/`@Bean` definitions, **auto-configuration** (`@EnableAutoConfiguration` + `@Conditional*`), `BeanFactoryPostProcessor`s, register `BeanPostProcessor`s, create embedded **web server** (Tomcat), **instantiate singleton beans** (DI, `@PostConstruct`, AOP proxies), publish `ContextRefreshedEvent`, start the web server.
7. Run `CommandLineRunner` / `ApplicationRunner` beans -> `ApplicationReadyEvent` (readiness = accepting traffic).

```java
@SpringBootApplication       // = @Configuration + @EnableAutoConfiguration + @ComponentScan
public class App { public static void main(String[] a) { SpringApplication.run(App.class, a); } }

@Component
class WarmUp implements ApplicationRunner {
    public void run(ApplicationArguments args) { cache.preload(); }
}
```

## 4.4 `@Bean` vs `@Component`
- `@Component` (and `@Service`, `@Repository`, `@Controller`) - **class-level**, detected by component scanning; you own the class.
- `@Bean` - **method-level** in a `@Configuration` class; you explicitly construct the object. Use for **third-party classes** you can't annotate, or conditional/complex construction.
- `@Configuration` classes are CGLIB-proxied so inter-`@Bean` calls return the singleton ("full mode"); `@Bean` in plain `@Component` is "lite mode" (no proxy).

```java
@Configuration
class HttpConfig {
    @Bean
    RestClient paymentClient(RestClient.Builder b, @Value("${payments.url}") String url) {
        return b.baseUrl(url)
                .requestFactory(new JdkClientHttpRequestFactory(
                        HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()))
                .build();
    }
}
@Service class PricingService { }   // component scanned
```

## 4.5 How does Spring create and inject a bean? / Dependency injection / Bean lifecycle
1. **Scan & register** `BeanDefinition`s (class, scope, deps, init/destroy).
2. `BeanFactoryPostProcessor`s tweak definitions (placeholders `${}`).
3. For each singleton: **instantiate** (constructor resolution via reflection; constructor args resolved recursively from the container) -> **populate properties** (`@Autowired` field/setter by `AutowiredAnnotationBeanPostProcessor`) -> **Aware callbacks** (`BeanNameAware`, `ApplicationContextAware`) -> `BeanPostProcessor.postProcessBeforeInitialization` (**`@PostConstruct`** runs here) -> `InitializingBean.afterPropertiesSet` -> custom `init-method` -> `postProcessAfterInitialization` (**AOP proxies created here**: `@Transactional`, `@Async`, `@Cacheable`) -> ready.
4. On shutdown: `@PreDestroy` -> `DisposableBean.destroy` -> custom destroy.

**Prefer constructor injection** (immutability, testability, fails fast, can detect cycles).
```java
@Service
public class CheckoutService {
    private final PaymentGateway gateway;
    private final InventoryClient inventory;

    public CheckoutService(PaymentGateway gateway, InventoryClient inventory) { // single ctor -> no @Autowired needed
        this.gateway = gateway; this.inventory = inventory;
    }

    @PostConstruct void init() { /* deps are injected here; runs once, before the bean is put in service */ }
    @PreDestroy  void close() { gateway.flush(); }
}
```
**`@Value` field is null inside the constructor - why?** Field/setter injection happens **after** the constructor runs (instantiate -> populate). Use constructor parameters (`@Value("${x}") String x`) or `@PostConstruct`, or `@ConfigurationProperties`.
```java
@ConfigurationProperties(prefix = "payments")
public record PaymentProps(@NotBlank String url, Duration timeout, int maxRetries) {}
```

## 4.6 `@Primary` vs `@Qualifier`; multiple beans of the same type
If multiple candidates exist and no disambiguation -> `NoUniqueBeanDefinitionException`. Resolution order: `@Qualifier` (explicit) -> `@Primary` (default choice) -> **parameter/field name matching bean name** (fallback) -> otherwise fail. Collections: inject `List<T>` / `Map<String,T>` to get all.
```java
@Bean @Primary PaymentGateway stripe()  { return new StripeGateway(); }
@Bean("paypal") PaymentGateway paypal() { return new PaypalGateway(); }

@Service class A { A(PaymentGateway g) {} }                                // gets stripe (@Primary)
@Service class B { B(@Qualifier("paypal") PaymentGateway g) {} }           // explicit
@Service class C { C(Map<String, PaymentGateway> all) {} }                 // strategy pattern: key = bean name
```

## 4.7 `@Transactional` - how does it work internally? Why does it fail on private methods / self-invocation?
- Spring creates an **AOP proxy** (JDK dynamic proxy for interfaces, CGLIB subclass otherwise) around the bean. The proxy's `TransactionInterceptor`:
  1. Gets `PlatformTransactionManager`; begins a tx (obtains a connection, `setAutoCommit(false)`, binds it to the thread via `TransactionSynchronizationManager`/`ThreadLocal`).
  2. Invokes the target.
  3. **Commit** on normal return; **rollback** on `RuntimeException`/`Error` (default).
  4. Releases the connection.
- **Private method / self-invocation (`this.other()`)**: the call never goes through the proxy -> no interceptor -> **silently no transaction**. Also `final`/`static` methods with CGLIB; non-Spring-managed objects.
  Fixes: move method to another bean, inject self, use `TransactionTemplate`, or AspectJ mode.
- **Checked exception -> no rollback by default.** Use `@Transactional(rollbackFor = Exception.class)`.
- **Catching the exception inside** the transactional method -> the proxy never sees it -> **commit** of partial writes. Rethrow, or call `TransactionAspectSupport.currentTransactionStatus().setRollbackOnly()`. With nested `@Transactional` (REQUIRED) where the inner marks rollback-only and the outer swallows it -> `UnexpectedRollbackException`.
- Other traps: `readOnly=true` is a hint; propagation `REQUIRES_NEW` suspends the outer tx and takes **another** connection (pool exhaustion risk); don't do remote calls inside tx; transactions are thread-bound (not across `@Async`).

```java
@Service
@RequiredArgsConstructor
class TransferService {
    private final AccountRepository repo;
    private final TransactionTemplate tx;

    @Transactional(rollbackFor = Exception.class, isolation = Isolation.READ_COMMITTED, timeout = 5)
    public void transfer(UUID from, UUID to, BigDecimal amt) throws InsufficientFundsException {
        Account a = repo.findByIdForUpdate(from).orElseThrow();   // pessimistic lock
        Account b = repo.findByIdForUpdate(to).orElseThrow();
        a.debit(amt); b.credit(amt);
    }

    // Programmatic: no proxy limitation, explicit boundaries
    public void importRow(Row r) {
        tx.executeWithoutResult(s -> { repo.save(map(r)); });
    }
}
```

## 4.8 `@Async` method throws and nobody catches it - what happens?
- Returning `void`: exception can't propagate to the caller (different thread). It's handled by the **`AsyncUncaughtExceptionHandler`** (default: just logs at ERROR via `SimpleAsyncUncaughtExceptionHandler`) - the work is silently lost.
- Returning `Future`/`CompletableFuture`: exception is captured in the future; if nobody calls `get()/join()/exceptionally`, it's swallowed.
- Default executor in Boot is `applicationTaskExecutor`(`ThreadPoolTaskExecutor`; unbounded queue!). `@Async` also fails silently on self-invocation/private methods (same proxy rule), and `@EnableAsync` is required.

```java
@Configuration @EnableAsync
class AsyncConfig implements AsyncConfigurer {
    @Override public Executor getAsyncExecutor() {
        var ex = new ThreadPoolTaskExecutor();
        ex.setCorePoolSize(8); ex.setMaxPoolSize(32); ex.setQueueCapacity(200);
        ex.setThreadNamePrefix("async-");
        ex.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        ex.setTaskDecorator(new MdcTaskDecorator());     // propagate MDC / security context
        ex.initialize();
        return ex;
    }
    @Override public AsyncUncaughtExceptionHandler getAsyncUncaughtExceptionHandler() {
        return (ex, method, params) -> alerting.fire("Async failure in " + method.getName(), ex);
    }
}

@Async
public CompletableFuture<Void> sendEmail(Mail m) {
    try { mailer.send(m); return CompletableFuture.completedFuture(null); }
    catch (Exception e) { return CompletableFuture.failedFuture(e); }
}
```

## 4.9 Global exception handling: `@ControllerAdvice` + `@ExceptionHandler`
`@RestControllerAdvice` = `@ControllerAdvice` + `@ResponseBody`. Gives one place to map exceptions to consistent error payloads (RFC 7807 `ProblemDetail` in Spring 6).
```java
@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    @ExceptionHandler(ResourceNotFoundException.class)
    ProblemDetail notFound(ResourceNotFoundException ex) {
        var pd = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        pd.setTitle("Resource not found");
        return pd;
    }

    @ExceptionHandler(OptimisticLockingFailureException.class)
    ProblemDetail conflict(OptimisticLockingFailureException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Concurrent modification, retry");
    }

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
            HttpHeaders h, HttpStatusCode s, WebRequest r) {
        var pd = ProblemDetail.forStatus(HttpStatus.BAD_REQUEST);
        pd.setProperty("errors", ex.getFieldErrors().stream()
                .collect(Collectors.toMap(FieldError::getField, FieldError::getDefaultMessage, (a, b) -> a)));
        return ResponseEntity.badRequest().body(pd);
    }

    @ExceptionHandler(Exception.class)
    ProblemDetail fallback(Exception ex) {
        log.error("Unhandled", ex);                                // log once, here
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error");  // never leak stack traces
    }
}
```

## 4.10 Spring Boot startup takes 45s (or 90s and Kubernetes keeps restarting it)
**Diagnose**: `--debug` (condition report), `-Dspring.main.lazy-initialization=true` to test, Actuator `startup` endpoint with `BufferingApplicationStartup`, `-verbose:class`, JFR; look for slow beans (`@PostConstruct` doing DB/HTTP calls, cache preloads), Hibernate schema validation/Flyway migrations on large DBs, huge component-scan, many auto-configs, DNS/Vault/Config-server/Eureka waits, classpath scanning of fat jar, CPU limits (container gets 0.25 CPU -> JIT/startup crawls).
**Fix**: remove blocking init from startup (async/warm after ready), exclude unused auto-configs, lazy init, `spring.jpa.hibernate.ddl-auto=none`, CDS/AppCDS, **Spring AOT / GraalVM native**, Spring Boot 3.3 CRaC, give more CPU at startup.
**K8s restarts**: liveness probe killing the pod before it's up. Use a **startupProbe** (liveness/readiness only begin after it succeeds):
```yaml
startupProbe:
  httpGet: { path: /actuator/health/liveness, port: 8080 }
  failureThreshold: 30       # 30 * 5s = 150s allowed to start
  periodSeconds: 5
livenessProbe:
  httpGet: { path: /actuator/health/liveness, port: 8080 }
  periodSeconds: 10
  failureThreshold: 3
readinessProbe:
  httpGet: { path: /actuator/health/readiness, port: 8080 }
  periodSeconds: 5
```

## 4.11 After a Spring Boot upgrade, startup fails on a circular dependency
Since **Spring Boot 2.6**, circular references are **prohibited by default** (`spring.main.allow-circular-references=false`). Previously Spring resolved cycles (for setter/field injection) via early singleton references. Constructor-injection cycles never worked.
Proper fix: break the cycle - extract shared logic into a third bean, use events (`ApplicationEventPublisher`), `@Lazy` on one injection point, or `ObjectProvider<T>`. Temporary: set the property to `true`.
```java
@Service class A { A(@Lazy B b) { this.b = b; } private final B b; }
```

## 4.12 Spring Profiles in microservices
Profiles activate beans/properties per environment: `application-{profile}.yml`, `@Profile("prod")`, `spring.profiles.active=prod` (env var `SPRING_PROFILES_ACTIVE`), profile groups, `@ActiveProfiles("test")` in tests. In microservices: different datasource/Kafka/endpoints per env, feature toggles, local stubs vs real clients. Keep secrets out of yml (Vault / K8s Secrets); in K8s prefer ConfigMaps + env vars; use Spring Cloud Config for central management.
```java
@Configuration
class PaymentConfig {
    @Bean @Profile("prod")  PaymentGateway real()  { return new StripeGateway(); }
    @Bean @Profile("!prod") PaymentGateway fake()  { return new FakeGateway(); }
}
```
```yaml
spring:
  config.activate.on-profile: prod
  datasource.url: jdbc:postgresql://pg-prod:5432/orders
```

## 4.13 Other Spring Boot items
- **Why Spring Boot app reads `@Value` null in `static` field**: static fields aren't injected - use a setter or `@ConfigurationProperties`.
- **Open-in-view** (`spring.jpa.open-in-view`, default **true**): keeps the `EntityManager` open for the entire web request so lazy loading works in controllers/serializers. Anti-pattern (holds a DB connection through view rendering). Set `false` and load what you need in the service layer (see 5.4).

---

# 5. JPA, SQL & Databases

## 5.1 Database indexing - and can too many indexes hurt?
An index (usually **B+Tree**) is a sorted structure mapping column values to row locations: lookups O(log n) instead of a full scan.
- **Costs**: every `INSERT/UPDATE/DELETE` must update all indexes (write amplification), extra storage/memory (buffer cache), slower vacuum/maintenance, optimizer confusion. **Yes, too many indexes hurt writes.**
- Design: index columns in `WHERE`/`JOIN`/`ORDER BY`; **composite index order** = equality columns first, then range, then sort; leftmost-prefix rule; **covering index** (`INCLUDE`) avoids table lookups; partial indexes; low-cardinality columns (boolean) rarely help; functions on columns (`WHERE lower(email)=...`) bypass the index unless functional index; leading wildcard `LIKE '%x'` can't use B-tree.
```sql
CREATE INDEX CONCURRENTLY idx_orders_cust_status_created
    ON orders (customer_id, status, created_at DESC) INCLUDE (total);

CREATE INDEX idx_orders_pending ON orders (created_at) WHERE status = 'PENDING';   -- partial

EXPLAIN (ANALYZE, BUFFERS) SELECT ... ;      -- always verify: Index Scan vs Seq Scan
```

## 5.2 JPA query fine with 100 rows, 45 seconds with 1M rows. What's wrong?
Common causes (check in this order):
1. **Missing index** -> seq scan. `EXPLAIN ANALYZE`.
2. **N+1 queries** (lazy associations loaded in a loop) - 1M rows -> 1M extra queries. Fix: `JOIN FETCH`, `@EntityGraph`, `@BatchSize`, DTO projection.
3. **Fetching entire table into memory** (`findAll()`), no pagination -> use `Pageable`/keyset/streaming.
4. `OFFSET` pagination deep pages (cost grows with offset) -> keyset.
5. Loading entities when you need 3 columns -> **interface/DTO projections**.
6. `LIKE '%..%'`, functions on indexed columns, implicit type casts, `OR` conditions.
7. Persistence context growing (dirty checking on 1M entities) -> `flush()/clear()` in batches, `StatelessSession`.
8. Stale statistics / bad plan -> `ANALYZE`.
```java
public interface OrderRepo extends JpaRepository<Order, Long> {
    @EntityGraph(attributePaths = {"customer"})
    Page<Order> findByStatus(Status s, Pageable p);

    @Query("select new com.acme.OrderSummary(o.id, o.total, o.createdAt) from Order o where o.customerId = :cid")
    List<OrderSummary> summaries(@Param("cid") Long cid);

    @QueryHints(@QueryHint(name = "org.hibernate.fetchSize", value = "1000"))
    @Query("select o from Order o")
    Stream<Order> streamAll();              // use inside @Transactional(readOnly = true), close the stream
}
```

## 5.3 `saveAll()` on 10,000 entities issues 10,000 INSERTs - why?
1. `GenerationType.IDENTITY` **disables JDBC batching** in Hibernate (it must execute each INSERT immediately to get the generated id).
2. Batching isn't enabled.
Fix: use `SEQUENCE` with `allocationSize` (e.g., 50), and enable batching:
```yaml
spring.jpa.properties.hibernate:
  jdbc.batch_size: 50
  order_inserts: true
  order_updates: true
# PostgreSQL JDBC: add reWriteBatchedInserts=true to the URL
```
```java
@Id @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "order_seq")
@SequenceGenerator(name = "order_seq", sequenceName = "order_seq", allocationSize = 50)
private Long id;

// Chunk + clear the persistence context
@Transactional
public void importAll(List<Order> all) {
    int i = 0;
    for (Order o : all) {
        em.persist(o);
        if (++i % 50 == 0) { em.flush(); em.clear(); }
    }
}
```
For massive loads: JDBC `batchUpdate` / `COPY` (Postgres), `JdbcTemplate`.

## 5.4 `LazyInitializationException` in prod but not in dev; with `open-in-view=false`
Lazy associations are proxies that need an open session. The exception occurs when accessed **outside** the transaction/session (controller, JSON serialization, async thread). In dev it "works" because **Open-In-View** is on (default), or the data differs (cached in the 1st-level cache, association already loaded, different profile config/`enable_lazy_load_no_trans`, different data volume).
Fix (not `EAGER`!): load what the use case needs inside the service, and return DTOs.
```java
@Query("select o from Order o join fetch o.items where o.id = :id")
Optional<Order> findWithItems(@Param("id") Long id);

@Transactional(readOnly = true)
public OrderDto get(Long id) {
    return OrderMapper.toDto(repo.findWithItems(id).orElseThrow());   // map while session is open
}
```
Beware: `JOIN FETCH` on 2 collections -> `MultipleBagFetchException` / cartesian product; use `@BatchSize` or two queries.

## 5.5 Two transactions update the same row - one silently overwrites the other (lost update)
Under `READ_COMMITTED`, both read v1, both write -> last write wins. Fixes:
1. **Optimistic locking** (`@Version`) - `UPDATE ... WHERE id=? AND version=?`; 0 rows -> `OptimisticLockException`; retry or return 409. Best for low contention.
2. **Pessimistic locking** - `SELECT ... FOR UPDATE` (`@Lock(PESSIMISTIC_WRITE)`). Best for high contention; lock ordering to avoid DB deadlocks.
3. **Atomic DB update** - `UPDATE t SET balance = balance - :amt WHERE id=:id AND balance >= :amt`.
4. Higher isolation (`REPEATABLE READ`/`SERIALIZABLE`) with retry.
```java
@Entity
class Product {
    @Id Long id;
    int stock;
    @Version long version;
}

@Retryable(retryFor = OptimisticLockingFailureException.class, maxAttempts = 3,
           backoff = @Backoff(delay = 50, multiplier = 2, random = true))
@Transactional
public void rename(Long id, String name) { repo.findById(id).orElseThrow().setName(name); }

public interface ProductRepo extends JpaRepository<Product, Long> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "3000"))
    @Query("select p from Product p where p.id = :id")
    Optional<Product> lockById(@Param("id") Long id);
}
```

## 5.6 Two users buy the LAST product at the same time
Goal: exactly one succeeds. Best = **single atomic conditional UPDATE** (no read-then-write).
```java
public interface InventoryRepo extends JpaRepository<Inventory, Long> {
    @Modifying
    @Query("update Inventory i set i.stock = i.stock - :qty where i.sku = :sku and i.stock >= :qty")
    int reserve(@Param("sku") String sku, @Param("qty") int qty);   // returns rows updated
}

@Transactional
public Order purchase(String sku, int qty, UUID userId) {
    if (inventory.reserve(sku, qty) == 0) throw new OutOfStockException(sku);   // loser gets this
    return orders.save(Order.create(userId, sku, qty));
}

```
Alternatives: `@Version` + retry; `SELECT FOR UPDATE`; DB `CHECK (stock >= 0)` as a safety net; Redis `DECR`/Lua script for flash sales with async reconciliation; reservation pattern with TTL (hold stock for 10 min during payment), plus idempotency key so retries don't buy twice.


1. Optimistic Locking (@Version + Retry)

Hibernate adds AND version = :expectedVersion to the UPDATE. Both users read the row at version = 4. The winner updates stock = 0, version = 5. The loser updates 0 rows, triggering OptimisticLockingFailureException, which you catch and retry on a fresh transaction.
java
```java
@Entity
public class Inventory {
@Id
private Long id;

    @Column(unique = true, nullable = false)
    private String sku;

    private int stock;

    @Version
    private Long version;
}

@Service
public class CheckoutService {
private final InventoryRepo inventory;
private final OrderRepo orders;

    // Retries OUTSIDE @Transactional so each attempt starts a new transaction and reads fresh version
    @Retryable(
        retryFor = ObjectOptimisticLockingFailureException.class,
        maxAttempts = 3,
        backoff = @Backoff(delay = 20, multiplier = 2)
    )
    @Transactional
    public Order purchase(String sku, int qty, UUID userId) {
        Inventory item = inventory.findBySku(sku)
            .orElseThrow(() -> new IllegalArgumentException("Unknown SKU: " + sku));

        if (item.getStock() < qty) {
            throw new OutOfStockException(sku);
        }
        item.setStock(item.getStock() - qty);
        return orders.save(Order.create(userId, sku, qty));
    }
}
```
Use code with caution.
• Trade-off: Great when contention is low and you also validate other entity fields in Java. Under flash-sale traffic on one hot SKU, almost every request fails and burns CPU retrying.

2. Pessimistic Locking (SELECT ... FOR UPDATE)

The database locks the matching row when read. User B blocks at the SELECT until User A commits or rolls back, then sees stock = 0.
```java
public interface InventoryRepo extends JpaRepository<Inventory, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "2000"))
    @Query("select i from Inventory i where i.sku = :sku")
    Optional<Inventory> findBySkuForUpdate(@Param("sku") String sku);
}

@Transactional
public Order purchase(String sku, int qty, UUID userId) {
Inventory item = inventory.findBySkuForUpdate(sku)
.orElseThrow(() -> new IllegalArgumentException("Unknown SKU: " + sku));

    if (item.getStock() < qty) {
        throw new OutOfStockException(sku);
    }
    item.setStock(item.getStock() - qty);
    return orders.save(Order.create(userId, sku, qty));
}
```
• Trade-off: No retry logic needed and safe when business rules span multiple fields before updating. However, holding row locks holds database connections open—always set a lock timeout and lock rows in deterministic SKU order (ORDER BY sku) for multi-item carts to prevent deadlocks.

3. Database CHECK (stock >= 0) Safety Net

A schema-level constraint guarantees inventory can never go negative even if a future code change, batch job, or manual SQL script forgets the stock >= :qty guard.
sql
```java
ALTER TABLE inventory
ADD CONSTRAINT chk_inventory_stock_non_negative CHECK (stock >= 0);
Use code with caution.
java
@Transactional
public Order purchase(String sku, int qty, UUID userId) {
try {
if (inventory.reserve(sku, qty) == 0) {
throw new OutOfStockException(sku);
}
return orders.save(Order.create(userId, sku, qty));
} catch (DataIntegrityViolationException ex) {
// Triggered if an unguarded update hits chk_inventory_stock_non_negative
throw new OutOfStockException(sku);
}
}
```
• Trade-off: Almost zero overhead and protects data integrity across all services sharing the database. Treat it as defense-in-depth, not your primary concurrency check.

4. Redis Lua Script for Flash Sales + Async Reconciliation

When thousands of users hit the last unit in the same millisecond, a single Postgres row becomes a bottleneck. Redis runs Lua scripts single-threaded and atomically in memory, checking and decrementing in one round-trip before publishing a Kafka event for database persistence.
lua
```java
-- reserve_stock.lua: KEYS[1] = "stock:SKU-123", ARGV[1] = qty
local current = tonumber(redis.call('GET', KEYS[1]) or '-1')
local qty = tonumber(ARGV[1])
if current < qty then
return 0
end
redis.call('DECRBY', KEYS[1], qty)
return 1
Use code with caution.
java
public void reserveFlashSale(String sku, int qty, UUID userId, String requestId) {
Long ok = redis.execute(
reserveScript,
List.of("stock:" + sku),
String.valueOf(qty)
);
if (ok == null || ok == 0L) {
throw new OutOfStockException(sku);
}
kafkaTemplate.send("flash-sale-orders", sku, new ReserveEvent(requestId, sku, qty, userId));
}
```
• Reconciliation: The Kafka consumer applies the atomic SQL reserve(sku, qty) as the source of truth. If Redis and Postgres drift (for example, after a Redis failover), compensate by refunding/canceling the order and syncing the Redis key back from Postgres. Also run a periodic job comparing Redis counts against DB stock.

5. Reservation Pattern with TTL (10-Minute Payment Hold)

Real checkouts take seconds or minutes while the user enters card details or completes 3DS/UPI approval. Instead of holding a DB lock during payment, move units into a time-bounded hold row.
sql
```java
CREATE TABLE stock_reservation (
id          UUID PRIMARY KEY,
sku         VARCHAR(64) NOT NULL,
user_id     UUID NOT NULL,
qty         INT NOT NULL,
status      VARCHAR(16) NOT NULL, -- HELD | CONFIRMED | EXPIRED
expires_at  TIMESTAMPTZ NOT NULL
);
Use code with caution.
java
@Transactional
public StockReservation holdStock(String sku, int qty, UUID userId) {
if (inventory.reserve(sku, qty) == 0) {
throw new OutOfStockException(sku);
}
return reservations.save(new StockReservation(
UUID.randomUUID(), sku, userId, qty, "HELD", Instant.now().plus(Duration.ofMinutes(10))
));
}

@Transactional
public void confirmPayment(UUID reservationId) {
int updated = reservations.transitionStatus(reservationId, "HELD", "CONFIRMED");
if (updated == 0) {
throw new IllegalStateException("Reservation already expired or confirmed");
}
}

// Scheduled sweeper releases unpaid holds back to sellable stock
@Scheduled(fixedDelay = 30_000)
@Transactional
public void releaseExpiredHolds() {
List<StockReservation> expired = reservations.claimExpiredBatch(Instant.now(), 100);
for (StockReservation r : expired) {
inventory.release(r.getSku(), r.getQty()); // set stock = stock + :qty
}
}
```
• Trade-off: Prevents unpaid carts from starving real buyers. Notice confirmPayment and releaseExpiredHolds both guard on status = 'HELD' so a late webhook arriving at 10:01 cannot confirm a hold that was already returned to stock.

6. Idempotency Key (Preventing Double Purchases on Retries)

Even when only one user wins the last item, a client timeout or double-click can send the exact same request twice. Store a unique idempotency_key in the same database transaction as the stock decrement so a retry replays the original order instead of decrementing again (or falsely throwing OutOfStockException).
java
```java
@Entity
@Table(name = "orders")
public class Order {
@Id
private UUID id;

    @Column(name = "idempotency_key", unique = true, nullable = false)
    private String idempotencyKey;

    private UUID userId;
    private String sku;
    private int qty;
}
Use code with caution.
java
@Transactional
public Order purchase(String sku, int qty, UUID userId, String idempotencyKey) {
Optional<Order> existing = orders.findByIdempotencyKey(idempotencyKey);
if (existing.isPresent()) {
return existing.get();
}

    if (inventory.reserve(sku, qty) == 0) {
        throw new OutOfStockException(sku);
    }

    try {
        return orders.saveAndFlush(Order.create(userId, sku, qty, idempotencyKey));
    } catch (DataIntegrityViolationException ex) {
        // Two identical requests raced past the initial lookup:
        // transaction rolls back the stock decrement, caller fetches winning row
        return orders.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> ex);
    }
}
```
• Trade-off: Using a database unique constraint inside the transaction ensures that if two identical requests race simultaneously, the loser's transaction rolls back inventory.reserve(...) automatically—no extra unit is deducted. (Run the fallback findByIdempotencyKey outside the rolled-back transaction so Hibernate does not read from a marked-rollback session.)

## 5.7 `SELECT * FROM table1, table2` (10 rows, 20 rows). Then delete all 10 rows from table1.
- A comma join with no `WHERE` is a **Cartesian (CROSS) product**: **10 x 20 = 200 rows**, with columns of both tables.
- After deleting all rows of table1: the cross product of an empty set with anything = **0 rows** (table2 still has its 20 rows).
- Mind: `DELETE FROM table1` is DML, logged, rollbackable, fires triggers, may fail on FK constraints from child tables (or cascade); `TRUNCATE` is DDL-ish, fast, resets identity, can't have WHERE; in some DBs commits implicitly (MySQL/Oracle; PostgreSQL TRUNCATE is transactional).
```sql
SELECT COUNT(*) FROM table1, table2;          -- 200
DELETE FROM table1;                            -- 10 rows deleted
SELECT COUNT(*) FROM table1, table2;          -- 0
```

## 5.8 Connection pool: what and why
A pool of pre-opened, reusable DB connections (HikariCP default in Boot). Opening a connection costs TCP+TLS+auth (10s-100s ms) and DBs have limited connection capacity (each Postgres connection = a process, ~10MB).
Key settings: `maximumPoolSize` (small! ~ `(core_count * 2) + effective_spindle_count`; e.g. 10-20), `minimumIdle`, `connectionTimeout` (wait for a free connection), `maxLifetime` (< DB/LB timeout), `idleTimeout`, `leakDetectionThreshold`.
```yaml
spring.datasource.hikari:
  maximum-pool-size: 20
  minimum-idle: 5
  connection-timeout: 3000
  max-lifetime: 1500000
  leak-detection-threshold: 20000
  pool-name: orders-pool
```
Pitfalls: holding a connection while calling external HTTP in a tx; `REQUIRES_NEW` nested connections can **deadlock the pool** (all threads hold 1 connection, waiting for a 2nd); open-in-view; leaks (no close).

## 5.9 Scaling from 5 to 20 pods; Postgres starts rejecting connections
Total connections = pods x `maximumPoolSize` (+ other clients, replicas, jobs). 20 x 20 = 400 > Postgres `max_connections` (default 100). Fix:
- Compute budget: `pods * pool <= max_connections - reserved`; shrink per-pod pool (e.g., 5).
- Put **PgBouncer** (transaction pooling) / RDS Proxy in front; beware prepared statements & session state in transaction mode.
- Autoscaler `maxReplicas` bounded by the DB budget; read replicas; reduce time-in-transaction so smaller pools suffice.

## 5.10 3rd highest salary - without OFFSET (and variations)
```sql
-- 1) Subquery with LIMIT-less logic (portable)
SELECT MAX(salary) FROM employee
WHERE salary < (SELECT MAX(salary) FROM employee WHERE salary < (SELECT MAX(salary) FROM employee));

-- 2) Correlated count (generic N): number of DISTINCT salaries higher than this one = N-1
SELECT DISTINCT e1.salary
FROM employee e1
WHERE 2 = (SELECT COUNT(DISTINCT e2.salary) FROM employee e2 WHERE e2.salary > e1.salary);

-- 3) Window function - handles ties, returns the employee(s)
SELECT * FROM (
   SELECT e.*, DENSE_RANK() OVER (ORDER BY salary DESC) AS rnk FROM employee e
) t WHERE rnk = 3;

-- 4) TOP/FETCH variants (no OFFSET keyword): 
SELECT MIN(salary) FROM (SELECT DISTINCT salary FROM employee ORDER BY salary DESC FETCH FIRST 3 ROWS ONLY) t;
```
Note: `ROW_NUMBER` differs from `DENSE_RANK` with ties; `RANK` leaves gaps. Same with Java streams: see 9.2.

---

# 6. Microservices, Kafka, Redis, Kubernetes

## 6.1 Fault tolerance mechanisms (Circuit breaker, rate limiter, retry, ...)
| Pattern | Purpose |
|---|---|
| **Timeout** | Never wait forever; set connect + read timeouts everywhere |
| **Retry** (exp. backoff + jitter) | Recover from transient errors; only for idempotent ops; cap attempts |
| **Circuit Breaker** | After failure-rate threshold, **open** (fail fast) -> **half-open** (probe) -> **closed**. Stops hammering a dead service (answers "A keeps retrying, B never recovers") |
| **Bulkhead** | Isolate resources (thread/semaphore per dependency) so one slow dep can't exhaust the pool |
| **Rate limiter** | Cap calls/sec (protect self or downstream); token bucket / sliding window |
| **Fallback** | Cached value / default / degraded response |
| **Load shedding / backpressure** | Reject early when saturated |
| **Idempotency + DLQ** | Safe retries; park poison messages |

Resilience4j in Spring Boot:
```yaml
resilience4j:
  circuitbreaker.instances.inventory:
    sliding-window-type: COUNT_BASED
    sliding-window-size: 20
    failure-rate-threshold: 50
    slow-call-duration-threshold: 2s
    slow-call-rate-threshold: 80
    wait-duration-in-open-state: 30s
    permitted-number-of-calls-in-half-open-state: 5
  retry.instances.inventory:
    max-attempts: 3
    wait-duration: 200ms
    enable-exponential-backoff: true
    exponential-backoff-multiplier: 2
    enable-randomized-wait: true
    retry-exceptions: [java.io.IOException, java.util.concurrent.TimeoutException]
    ignore-exceptions: [com.acme.BusinessValidationException]
  ratelimiter.instances.inventory: { limit-for-period: 100, limit-refresh-period: 1s, timeout-duration: 0 }
  bulkhead.instances.inventory: { max-concurrent-calls: 20, max-wait-duration: 0 }
```
```java
@Service
class InventoryClient {
    @CircuitBreaker(name = "inventory", fallbackMethod = "fallback")
    @Bulkhead(name = "inventory")
    @RateLimiter(name = "inventory")
    @Retry(name = "inventory")                 // aspect order: Retry( CircuitBreaker( RateLimiter( Bulkhead( fn ))))
    public Stock getStock(String sku) {
        return rest.get().uri("/stock/{sku}", sku).retrieve().body(Stock.class);
    }

    Stock fallback(String sku, Throwable t) {   // same signature + Throwable
        log.warn("Inventory degraded for {}: {}", sku, t.toString());
        return Stock.unknown(sku);
    }
}
```
**Handling failures/retries in REST calls between microservices**: timeouts -> retry transient (5xx/IO, 429 honoring `Retry-After`) with backoff + jitter -> circuit breaker -> fallback; send an `Idempotency-Key` on POSTs; don't retry 4xx; propagate deadlines; retry at ONE layer only (retry storms multiply: 3x3x3 = 27 calls).

## 6.2 What is eventual consistency?
In a distributed system with replicated/partitioned data, if no new updates occur, **all replicas converge to the same value eventually** - reads may be stale in the meantime. Trade-off from CAP/PACELC: availability and low latency over immediate (strong) consistency. Examples: DNS, DynamoDB/Cassandra default reads, Kafka-driven read models (CQRS), cache vs DB, order -> inventory -> payment across services (**Saga** pattern).
Techniques: **outbox pattern** (atomic DB write + event), idempotent consumers, versioning/vector clocks/last-write-wins, read-your-writes via sticky routing or reading from primary, compensating transactions.

```java
// Transactional outbox: business write and event are in ONE local transaction
@Transactional
public void placeOrder(Order o) {
    orders.save(o);
    outbox.save(new OutboxEvent(UUID.randomUUID(), "order-created", o.getId().toString(), toJson(o)));
}
// A separate relay (poller or Debezium CDC) publishes outbox rows to Kafka, then marks them sent.
@Scheduled(fixedDelay = 500)
@SchedulerLock(name = "outboxRelay", lockAtMostFor = "30s")
public void relay() {
    outbox.findTop100ByPublishedFalseOrderByIdAsc().forEach(e -> {
        kafka.send(e.getTopic(), e.getKey(), e.getPayload()).join();   // block for ack
        e.markPublished();
    });
}
```

## 6.3 Idempotency in event-driven microservices consuming Kafka (at-least-once => duplicates)
Kafka gives at-least-once with manual commit; duplicates arise from retries, rebalances, producer resends. Make the **consumer's effect idempotent**:
1. Unique **event ID** (from producer) stored in a `processed_events` table with a **unique constraint**, inserted **in the same DB transaction** as the business change.
2. Or naturally idempotent ops (upsert, `SET status='PAID'`, version checks).
3. Producer side: `enable.idempotence=true`, `acks=all`; transactions / exactly-once for Kafka->Kafka.
```java
@KafkaListener(topics = "payments", groupId = "ledger")
@Transactional
public void on(ConsumerRecord<String, PaymentEvent> rec, Acknowledgment ack) {
    PaymentEvent e = rec.value();
    try {
        processed.saveAndFlush(new ProcessedEvent(e.eventId()));       // PK/unique on eventId
    } catch (DataIntegrityViolationException dup) {
        log.info("Duplicate {} skipped", e.eventId());
        ack.acknowledge(); return;
    }
    ledger.apply(e);                                                    // same tx => atomic with dedupe record
    ack.acknowledge();                                                  // commit offset AFTER processing
}
```
```yaml
spring.kafka:
  consumer: { enable-auto-commit: false, auto-offset-reset: earliest, isolation-level: read_committed,
              properties: { max.poll.records: 100, max.poll.interval.ms: 300000 } }
  listener.ack-mode: manual
  producer: { acks: all, properties: { enable.idempotence: true, max.in.flight.requests.per.connection: 5 } }
```
Add a `DefaultErrorHandler` with `DeadLetterPublishingRecoverer` and `ExponentialBackOff`.

## 6.4 Kafka backpressure - producers outpace consumers
Kafka is a **pull** model so consumers can't be overwhelmed directly, but **lag grows** (disk retention risk, stale processing). Handle:
- Monitor consumer lag (Burrow, `kafka-consumer-groups.sh`, Micrometer `records-lag-max`) and alert/autoscale (KEDA on lag).
- Scale consumers up to the **partition count**; increase partitions (mind ordering).
- Tune: `max.poll.records`, `fetch.min/max`, parallel processing per partition with key-ordered executors, batch listeners, batch DB writes.
- Slow downstream: `consumer.pause()/resume()`, bounded work queue, rate limit.
- Producer side: `buffer.memory`, `max.block.ms`, `linger.ms`/`batch.size`, quotas (`producer_byte_rate`), drop/sample/shed non-critical, compaction; ensure `max.poll.interval.ms` > worst-case processing time to avoid rebalance storms.
- Poison pills -> DLT so a single bad record doesn't block a partition.
```java
@KafkaListener(id = "enricher", topics = "events", containerFactory = "batchFactory")
void onBatch(List<ConsumerRecord<String, Event>> batch) {
    if (workQueue.remainingCapacity() < batch.size()) {
        registry.getListenerContainer("enricher").pause();   // apply backpressure
        scheduler.schedule(() -> registry.getListenerContainer("enricher").resume(), 1, SECONDS);
    }
    batch.forEach(r -> workQueue.offer(r));
}
```

## 6.5 Adding partitions to a Kafka topic breaks per-customer ordering - why?
Default partitioner: `partition = murmur2(key) % numPartitions`. Changing `numPartitions` changes the mapping, so a customer's **new** events may go to a different partition than their **older, unconsumed** events -> two consumers process them concurrently/out of order. Ordering is guaranteed only **within a partition**. Fix: over-provision partitions up front; when adding, drain the topic first or create a new topic + migrate with a cutover; use a custom stable partitioner (consistent hashing/virtual buckets); make consumers tolerate reordering (version/sequence numbers per aggregate).

## 6.6 Redis: memory limit hit and writes begin failing - which config?
`maxmemory` + **`maxmemory-policy`**. Default policy is **`noeviction`** -> writes return `OOM command not allowed when used memory > 'maxmemory'`. Choose by use case: `allkeys-lru` / `allkeys-lfu` (pure cache), `volatile-lru/ttl` (evict only keys with TTL), `allkeys-random`. Always set TTLs, size the instance, avoid giant keys, monitor `used_memory`, `evicted_keys`.
```conf
maxmemory 4gb
maxmemory-policy allkeys-lfu
```

## 6.7 Redis cache working but DB load is still 100% - what's wrong?
- **Low hit ratio**: poor key design, short TTL, cache not populated for the hot path, caching only after the first slow call.
- **Cache penetration**: requests for non-existent keys always miss -> cache negative results (short TTL) / Bloom filter.
- **Cache stampede / thundering herd**: hot key expires, thousands hit the DB -> single-flight lock, TTL jitter, stale-while-revalidate, refresh-ahead.
- **Writes** dominate; cache is only for reads; heavy **invalidation** on every update.
- Cache bypassed (`@Cacheable` self-invocation = proxy issue!, wrong key/`unless`), serialization changes, evictions (`maxmemory` too small), N+1 behind the cache, expensive queries not cacheable (analytics).
```java
public Product get(String id) {
    String key = "product:" + id;
    String json = redis.opsForValue().get(key);
    if (json != null) return "NULL".equals(json) ? null : parse(json);

    RLock lock = redisson.getLock("lock:" + key);         // single-flight per key
    lock.lock(5, TimeUnit.SECONDS);
    try {
        json = redis.opsForValue().get(key);              // double-check
        if (json != null) return "NULL".equals(json) ? null : parse(json);
        Product p = repo.findById(id).orElse(null);
        long ttl = 300 + ThreadLocalRandom.current().nextInt(60);       // jitter
        redis.opsForValue().set(key, p == null ? "NULL" : toJson(p), p == null ? 30 : ttl, TimeUnit.SECONDS);
        return p;
    } finally { if (lock.isHeldByCurrentThread()) lock.unlock(); }
}
```

## 6.8 One Redis Cluster node at 100% CPU while others idle
**Hot key / hot slot**: Redis Cluster shards by `CRC16(key) % 16384`; each key lives on exactly one master, so a super-popular key (or a hash-tag `{user}` that forces many keys into one slot, or a big sorted set / expensive commands like `KEYS`, `SMEMBERS` on huge set, big Lua) saturates a single-threaded node.
Diagnose: `redis-cli --hotkeys` (needs LFU policy), `--bigkeys`, `SLOWLOG GET`, `INFO commandstats`, `MONITOR` briefly.
Fix: **local in-process cache (Caffeine) for hot keys** with short TTL, key **sharding** (`key:{0..N}` and random suffix on read), read from replicas (`READONLY`), split big keys, avoid hash-tags that skew, resharding slots.

## 6.9 Kubernetes liveness vs readiness (with multiple replicas)
- **Liveness**: "Is the process wedged?" Failing -> kubelet **restarts the container**. Keep it cheap and *local* (never check downstream DB/other services, or one DB blip restarts every pod -> cascading outage).
- **Readiness**: "Can I serve traffic now?" Failing -> pod is removed from the **Service endpoints** (no traffic) but **not restarted**. It can check dependencies critical to serving; used during warm-up, overload, or draining.
- **Startup**: gates the other two for slow-starting apps.
- With N replicas: each pod is evaluated independently; the Service load balances only across Ready pods; rolling updates only proceed as new pods become Ready (with `maxUnavailable`/`maxSurge`), giving zero downtime.
```yaml
apiVersion: apps/v1
kind: Deployment
spec:
  replicas: 4
  strategy: { rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }, type: RollingUpdate }
  template:
    spec:
      terminationGracePeriodSeconds: 45
      containers:
      - name: orders
        lifecycle: { preStop: { exec: { command: ["sleep","10"] } } }   # let LB deregister before SIGTERM
        readinessProbe: { httpGet: { path: /actuator/health/readiness, port: 8080 }, periodSeconds: 5, failureThreshold: 3 }
        livenessProbe:  { httpGet: { path: /actuator/health/liveness,  port: 8080 }, periodSeconds: 10, failureThreshold: 3 }
        startupProbe:   { httpGet: { path: /actuator/health/liveness,  port: 8080 }, periodSeconds: 5, failureThreshold: 30 }
```
```yaml
# application.yml - graceful shutdown + probes
server.shutdown: graceful
spring.lifecycle.timeout-per-shutdown-phase: 30s
management.endpoint.health.probes.enabled: true
```

## 6.10 Upgrade a microservice with zero downtime and no consumer impact
- **Deployment**: rolling update (`maxUnavailable: 0`), **readiness gating**, graceful shutdown + preStop; or **blue-green** (switch traffic atomically) or **canary** (1% -> 100% with automated rollback on SLO breach; Argo Rollouts/Istio).
- **Backward-compatible API**: additive changes only; version (`/v2`) for breaking; tolerant reader; consumer-driven contract tests (Pact); deprecate then remove.
- **DB schema**: **expand/contract (parallel change)**: (1) add new nullable column/table, (2) deploy code that writes both / reads old, (3) backfill, (4) switch reads, (5) drop old later. Never a destructive migration in the same release (old pods still run). Flyway/Liquibase with backward-compatible migrations.
- **Messaging**: schema registry with BACKWARD/FORWARD compatibility (Avro/Protobuf); old consumers ignore unknown fields; dual-publish for breaking changes.
- **Feature flags** to decouple deploy from release; fast rollback plan; PodDisruptionBudget.

## 6.11 Idempotent REST APIs (payment API receives the same request twice)
GET/PUT/DELETE are idempotent by definition; POST is not -> require an **`Idempotency-Key`** header; store key + request hash + response; replay the stored response on duplicates; handle concurrent duplicates with a unique constraint/lock.
```java
@Transactional
public PaymentResponse pay(String key, PaymentRequest req) {
    String hash = sha256(json(req));
    try {
        idemRepo.saveAndFlush(new IdempotencyRecord(key, hash, Status.IN_PROGRESS));   // PK = key
    } catch (DataIntegrityViolationException e) {
        IdempotencyRecord rec = idemRepo.findById(key).orElseThrow();
        if (!rec.getRequestHash().equals(hash)) throw new UnprocessableException("Key reused with different payload");
        if (rec.getStatus() == Status.IN_PROGRESS) throw new ConflictException("Request in progress");  // 409
        return rec.getResponse();                       // replay original result
    }
    PaymentResponse resp = gateway.charge(req);          // pass key downstream too (e.g., Stripe)
    idemRepo.complete(key, resp);
    return resp;
}
```
Redis variant: `SET idem:{key} IN_PROGRESS NX EX 86400`. Expire keys after 24-72h.

## 6.12 Monolith vs Microservices; SQL vs NoSQL
- **Monolith**: single deployable; simple dev/test/ops, in-process calls and ACID tx; scaling is all-or-nothing; large codebase coupling. Start here ("modular monolith").
- **Microservices**: independently deployable/scalable services per bounded context, team autonomy, polyglot; cost: network failures, distributed tx (sagas), eventual consistency, observability, ops complexity. Use when org/scale demands it.
- **SQL**: relational, ACID, joins, strong schema; vertical scale / read replicas / sharding is harder. **NoSQL**: document (Mongo), key-value (Redis/Dynamo), wide-column (Cassandra), graph; flexible schema, horizontal scale, tunable consistency; weaker joins/transactions. Choose by access pattern and consistency needs - often polyglot persistence.

## 6.13 Pagination for large datasets
`OFFSET n LIMIT m` is O(n) - deep pages are slow and unstable under concurrent inserts. Use **keyset (seek) pagination**.
```sql
-- OFFSET (avoid for deep pages)
SELECT * FROM orders ORDER BY id LIMIT 50 OFFSET 1000000;       -- scans 1,000,050 rows

-- Keyset: pass the last seen (created_at, id)
SELECT * FROM orders
WHERE (created_at, id) < (:lastCreatedAt, :lastId)
ORDER BY created_at DESC, id DESC
LIMIT 50;                                                       -- uses index (created_at, id)
```
```java
public record Page<T>(List<T> items, String nextCursor) {}

public Page<OrderDto> list(String cursor, int size) {
    Cursor c = Cursor.decode(cursor);                              // base64(createdAt|id)
    List<Order> rows = repo.seek(c.createdAt(), c.id(), PageRequest.of(0, size + 1));
    boolean more = rows.size() > size;
    List<Order> page = more ? rows.subList(0, size) : rows;
    return new Page<>(page.stream().map(OrderDto::from).toList(),
                      more ? Cursor.of(page.get(page.size() - 1)).encode() : null);
}
```

## 6.14 Designing for high throughput and low latency
- Measure first (p50/p95/p99, RED/USE metrics); define SLOs.
- Reduce work: cache (local Caffeine -> Redis -> DB), avoid N+1, batch, compress, pagination, projections.
- Concurrency: non-blocking/virtual threads, bounded pools, async IO, parallel fan-out with timeouts.
- Data: indexes, read replicas, CQRS, partitioning/sharding, connection pool sized properly.
- Messaging to decouple/absorb bursts (Kafka); backpressure & load shedding.
- Network: keep-alive/HTTP2, CDN, co-locate, gRPC/protobuf for internal.
- JVM: right GC (G1/ZGC), warm-up, avoid allocation in hot paths.
- Resilience: timeouts, circuit breakers, bulkheads.
- Scale horizontally behind LB; stateless services; autoscale on lag/CPU/RPS.

## 6.15 REST API best practices
Nouns + plural resources (`/orders/{id}`), correct verbs & status codes (201 + `Location`, 204, 400, 401, 403, 404, 409, 422, 429 + `Retry-After`), versioning (`/v1` or header), pagination/filtering/sorting, **idempotency keys**, validation (`@Valid`), consistent error format (RFC 7807), HATEOAS optional, ETag/conditional requests (`If-Match` for optimistic concurrency), compression, rate limiting, OpenAPI docs, security (TLS, OAuth2), correlation IDs, don't expose entities (use DTOs).

## 6.16 Google Cloud IAM vs Azure Active Directory (Microsoft Entra ID)
- **Azure AD / Entra ID** is primarily an **identity provider** (users, groups, apps/service principals, SSO, MFA, conditional access, OAuth2/OIDC/SAML). Azure resource authorization is done by **Azure RBAC** (role assignments at management group/subscription/resource group/resource scope), separate from Entra directory roles.
- **GCP IAM** is an **authorization** system: *who* (member: Google account, group, service account, Workspace/Cloud Identity domain) can do *what* (role = set of permissions) on *which resource*, via policy bindings inherited down **Organization -> Folder -> Project -> Resource**. Identity itself lives in **Cloud Identity / Google Workspace**; workload identity federation for external IdPs.
- Rough mapping: Entra ID <-> Cloud Identity/Workspace (identity); Azure RBAC <-> GCP IAM (authorization); Service Principal/Managed Identity <-> Service Account; Management Group/Subscription <-> Org/Folder/Project. GCP IAM supports allow + deny policies and conditions; Azure has deny assignments/Conditions and PIM for just-in-time access.

---

# 7. Security

## 7.1 Authentication vs Authorization
- **Authentication (AuthN)**: *who are you?* (password, OTP, certificate, OIDC login) -> 401 Unauthorized.
- **Authorization (AuthZ)**: *what may you do?* (roles/permissions/ABAC/ownership) -> 403 Forbidden.
```java
@Configuration @EnableMethodSecurity
class SecurityConfig {
    @Bean SecurityFilterChain chain(HttpSecurity http) throws Exception {
        return http
            .csrf(csrf -> csrf.disable())                                   // stateless API
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(a -> a
                .requestMatchers("/actuator/health/**").permitAll()
                .requestMatchers(HttpMethod.DELETE, "/api/**").hasRole("ADMIN")
                .anyRequest().authenticated())
            .oauth2ResourceServer(o -> o.jwt(Customizer.withDefaults()))
            .build();
    }
}
@PreAuthorize("hasAuthority('SCOPE_orders.read') and #userId == authentication.name")
public List<Order> ordersOf(String userId) { ... }
```

## 7.2 JWT valid 30 minutes after logout - why, and what to change?
JWTs are **stateless and self-contained**: the resource server verifies signature + `exp` only, no server-side session, so "logout" just discards the client's copy; a stolen token stays valid until `exp`.
Fixes:
- **Short-lived access tokens (5-15 min)** + **refresh tokens** (rotated, stored server-side, revoked on logout).
- **Denylist** (Redis keyed by `jti`, TTL = remaining lifetime) checked on each request (adds state/lookup).
- Per-user **token version / `iat` cutoff** ("revoke all before T").
- Opaque tokens + introspection for sensitive systems; sender-constrained tokens (DPoP/mTLS).
```java
@Component
class RevocationFilter extends OncePerRequestFilter {
    private final StringRedisTemplate redis;
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        if (SecurityContextHolder.getContext().getAuthentication() instanceof JwtAuthenticationToken t
                && Boolean.TRUE.equals(redis.hasKey("revoked:" + t.getToken().getId()))) {
            res.sendError(401, "Token revoked"); return;
        }
        chain.doFilter(req, res);
    }
}
// logout: redis.opsForValue().set("revoked:" + jti, "1", Duration.between(now, exp));
```

---

# 8. Production Debugging Scenarios

## 8.1 API p50 is 20 ms, spikes to 8 s under load, no errors in logs - where to start?
Symptoms of **queueing/saturation**, not failures.
1. Dashboards: RPS, latency percentiles, saturation of every pool: Tomcat threads busy, **Hikari pending connections/`connection-timeout`**, executor queue sizes, Kafka/HTTP client pools.
2. **Thread dump** during spike: many threads `WAITING/BLOCKED` on `HikariPool.getConnection`, a lock, or socket read -> bottleneck identified.
3. GC pauses (`-Xlog:gc`), CPU throttling in container (cgroup `cpu.stat throttled`), swap.
4. DB: slow queries/lock waits/connection max; downstream dependency latency and its timeouts (8 s may equal a default timeout!).
5. Distributed tracing (Tempo/Jaeger/Zipkin) to find the slow span; load-test reproduce.
6. Remedies: bounded pools & timeouts, bulkheads, cache, fix query, scale, shed load.

## 8.2 Feature deployed Friday evening; Monday everything is slow; nobody touched code
Time-delayed failures: **resource leak** (memory/ThreadLocal/connections/file descriptors, GC death spiral), **data growth** (table/queue/log/cache grows until a threshold - missing index now matters), **scheduled jobs** (Monday batch, weekly report, cron), **cache TTL/expiry cycle**, **monthly/weekly traffic pattern** (Monday peak), **log/disk full**, **certificate/token expiry**, **connection pool leak** (reaches max after N hours), unbounded queue backlog, **autovacuum/stats**, cache warmed state lost after restart. Approach: timeline correlate metrics since the deploy (heap after GC, threads, connections, queue depth, disk), diff config/flags, compare dumps, roll back or flag off the feature to confirm.

## 8.3 The database works in dev but crashes in QA
Diff the environments systematically: **data volume/shape** (dev has 100 rows, QA millions; missing indexes), **config** (profiles, pool size, `ddl-auto`, timeouts), **DB version/engine settings/collation/timezone/charset**, **schema drift** (Flyway checksum, missing migration), **credentials/permissions/network** (security groups, SSL, DNS), **connection limits** (`too many connections`), **concurrency** (QA load/tests in parallel), **resources** (memory/disk limits), **seed/test data** (FK/unique violations). Read the actual exception & DB logs first, reproduce with a QA data snapshot locally (Testcontainers with the same DB version).
```java
@Testcontainers
class RepoIT {
    @Container static PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
    @DynamicPropertySource static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", pg::getJdbcUrl);
        r.add("spring.datasource.username", pg::getUsername);
        r.add("spring.datasource.password", pg::getPassword);
    }
}
```

## 8.4 Debugging a slow Spring Boot API - checklist
1. Reproduce + measure (Actuator/Micrometer `http.server.requests`, tracing).
2. Which layer? Controller -> service -> DB -> external call. Trace spans.
3. DB: slow query log, `EXPLAIN ANALYZE`, N+1 (`hibernate.generate_statistics`, `spring.jpa.show-sql` in dev), missing index, pool wait.
4. External calls: timeouts, retries, serial calls that could run in parallel.
5. JVM: GC, CPU, thread dump, flame graph (async-profiler), allocation rate.
6. Serialization of large payloads, logging overhead (sync appenders), `@Transactional` scope too wide.
7. Fix highest-impact first; re-measure.

## 8.5 `@Transactional` private method silently fails; `@Cacheable`/`@Async` too
All **proxy-based** AOP: only calls through the Spring proxy get the advice. Private, `final` (CGLIB), `static`, and self-invoked methods bypass it. See 4.7. Spring 6 even warns/rejects some cases; with AspectJ weaving (`@EnableTransactionManagement(mode = ASPECTJ)`) private methods are supported.

---

# 9. Coding Problems

## 9.1 First unique (non-repeating) character using streams
```java
public static Optional<Character> firstUniqueChar(String s) {
    Map<Character, Long> freq = s.chars()
            .mapToObj(c -> (char) c)
            .collect(Collectors.groupingBy(Function.identity(), LinkedHashMap::new, Collectors.counting()));
    //                                                          ^ keeps insertion (first-seen) order
    return freq.entrySet().stream()
            .filter(e -> e.getValue() == 1)
            .map(Map.Entry::getKey)
            .findFirst();
}
// firstUniqueChar("swiss")  -> Optional[w]
// firstUniqueChar("aabb")   -> Optional.empty

// Index version (LeetCode 387), O(n), no streams
static int firstUniqIndex(String s) {
    int[] cnt = new int[26];
    for (char c : s.toCharArray()) cnt[c - 'a']++;
    for (int i = 0; i < s.length(); i++) if (cnt[s.charAt(i) - 'a'] == 1) return i;
    return -1;
}
```
(Use `codePoints()` for Unicode beyond BMP.)

## 9.2 Employee with the 3rd largest salary using Java streams
```java
Optional<Employee> third = employees.stream()
        .sorted(Comparator.comparingDouble(Employee::salary).reversed())
        .map(Employee::salary).distinct()                       // distinct salaries
        .skip(2).findFirst()
        .flatMap(sal -> employees.stream().filter(e -> e.salary() == sal).findFirst());

// All employees tied at the 3rd highest salary
List<Employee> thirdAll = employees.stream()
        .collect(Collectors.groupingBy(Employee::salary, TreeMap::new, Collectors.toList()))
        .descendingMap().values().stream().skip(2).findFirst().orElse(List.of());
```
SQL versions: see 5.10.

## 9.3 Merge Intervals / Insert Interval: `[[1,3],[5,8]]` + `[2,6]` -> `[[1,8]]`
O(n) single pass: add intervals ending before the new one, merge overlapping, add the rest.
```java
public static int[][] insert(int[][] intervals, int[] nw) {
    List<int[]> res = new ArrayList<>();
    int i = 0, n = intervals.length;

    while (i < n && intervals[i][1] < nw[0]) res.add(intervals[i++]);           // entirely before

    while (i < n && intervals[i][0] <= nw[1]) {                                 // overlapping
        nw[0] = Math.min(nw[0], intervals[i][0]);
        nw[1] = Math.max(nw[1], intervals[i][1]);
        i++;
    }
    res.add(nw);

    while (i < n) res.add(intervals[i++]);                                      // entirely after
    return res.toArray(new int[0][]);
}
// insert({{1,3},{5,8}}, {2,6}) -> [[1,8]]

// Plain "merge intervals" (unsorted input)
public static int[][] merge(int[][] a) {
    Arrays.sort(a, Comparator.comparingInt(x -> x[0]));
    List<int[]> out = new ArrayList<>();
    for (int[] cur : a) {
        if (out.isEmpty() || out.get(out.size() - 1)[1] < cur[0]) out.add(cur);
        else out.get(out.size() - 1)[1] = Math.max(out.get(out.size() - 1)[1], cur[1]);
    }
    return out.toArray(new int[0][]);
}
```

## 9.4 LRU Cache design
Hash map (O(1) lookup) + doubly linked list (O(1) recency reorder). Java shortcut: `LinkedHashMap` in access-order mode. Production: **Caffeine**.
```java
// Simple, single-threaded
public class LruCache<K, V> extends LinkedHashMap<K, V> {
    private final int capacity;
    public LruCache(int capacity) { super(16, 0.75f, true); this.capacity = capacity; }   // true = access order
    @Override protected boolean removeEldestEntry(Map.Entry<K, V> e) { return size() > capacity; }
}
// thread-safe wrapper: Collections.synchronizedMap(new LruCache<>(1000))

// Explicit implementation (what interviewers want to see) + lock
public class LRU<K, V> {
    private class Node { K k; V v; Node prev, next; Node(K k, V v) { this.k = k; this.v = v; } }
    private final Map<K, Node> map = new HashMap<>();
    private final Node head = new Node(null, null), tail = new Node(null, null);
    private final int cap;
    private final ReentrantLock lock = new ReentrantLock();

    public LRU(int cap) { this.cap = cap; head.next = tail; tail.prev = head; }

    public V get(K k) {
        lock.lock();
        try {
            Node n = map.get(k);
            if (n == null) return null;
            unlink(n); addFront(n);
            return n.v;
        } finally { lock.unlock(); }
    }
    public void put(K k, V v) {
        lock.lock();
        try {
            Node n = map.get(k);
            if (n != null) { n.v = v; unlink(n); addFront(n); return; }
            if (map.size() == cap) { Node lru = tail.prev; unlink(lru); map.remove(lru.k); }
            n = new Node(k, v); map.put(k, n); addFront(n);
        } finally { lock.unlock(); }
    }
    private void unlink(Node n) { n.prev.next = n.next; n.next.prev = n.prev; }
    private void addFront(Node n) { n.next = head.next; n.prev = head; head.next.prev = n; head.next = n; }
}

// Production
Cache<String, Product> cache = Caffeine.newBuilder()
        .maximumSize(10_000).expireAfterWrite(Duration.ofMinutes(10)).recordStats().build();
```

## 9.5 Live coding: business logic for a controller (pattern)
Typical task: implement `POST /orders` and `GET /orders/{id}`. Show layering, validation, transactions, error mapping, idempotency, DTOs.
```java
public record CreateOrderRequest(@NotNull UUID customerId,
                                 @NotEmpty List<@Valid Item> items) {
    public record Item(@NotBlank String sku, @Min(1) int qty) {}
}
public record OrderDto(UUID id, String status, BigDecimal total) {}

@Service
@RequiredArgsConstructor
class OrderService {
    private final OrderRepository orders;
    private final InventoryRepo inventory;
    private final PricingClient pricing;

    @Transactional
    public OrderDto create(CreateOrderRequest req, String idemKey) {
        return orders.findByIdempotencyKey(idemKey).map(OrderDto::from).orElseGet(() -> {
            BigDecimal total = BigDecimal.ZERO;
            for (var it : req.items()) {
                if (inventory.reserve(it.sku(), it.qty()) == 0) throw new OutOfStockException(it.sku());
                total = total.add(pricing.price(it.sku()).multiply(BigDecimal.valueOf(it.qty())));
            }
            Order o = orders.save(Order.create(req.customerId(), total, idemKey));
            return OrderDto.from(o);
        });
    }

    @Transactional(readOnly = true)
    public OrderDto find(UUID id) {
        return orders.findById(id).map(OrderDto::from)
                .orElseThrow(() -> new ResourceNotFoundException("Order " + id));
    }
}
```
Checklist while coding aloud: validation -> idempotency -> transaction boundary -> concurrency (stock) -> error handling -> logging/metrics -> tests.

## 9.6 Rate limiter (token bucket) - small, thread-safe
```java
public final class TokenBucket {
    private final long capacity, refillPerSec;
    private double tokens;
    private long lastNanos = System.nanoTime();

    public TokenBucket(long capacity, long refillPerSec) { this.capacity = capacity; this.refillPerSec = refillPerSec; this.tokens = capacity; }

    public synchronized boolean tryAcquire() {
        long now = System.nanoTime();
        tokens = Math.min(capacity, tokens + (now - lastNanos) / 1e9 * refillPerSec);
        lastNanos = now;
        if (tokens >= 1) { tokens -= 1; return true; }
        return false;
    }
}
// Distributed: Redis Lua script / Bucket4j + Redis; or API gateway (Envoy, Kong, Spring Cloud Gateway RequestRateLimiter)
```

## 9.7 Retry with exponential backoff + jitter (no library)
```java
public static <T> T retry(Callable<T> op, int maxAttempts, Duration base) throws Exception {
    for (int attempt = 1; ; attempt++) {
        try { return op.call(); }
        catch (IOException | TimeoutException e) {                    // retry only transient errors
            if (attempt == maxAttempts) throw e;
            long cap = base.toMillis() * (1L << (attempt - 1));
            Thread.sleep(ThreadLocalRandom.current().nextLong(cap / 2, cap + 1));   // "equal jitter"
        }
    }
}
```

---

# 10. Spring Boot Internals Deep Dive

> Version notes: Spring Boot 3.x / Spring 6 / Jakarta EE. Where 2.x differed, it is called out.

## 10.1 How does Spring Boot decide which auto-configuration to apply?
1. `@SpringBootApplication` includes `@EnableAutoConfiguration`, which does `@Import(AutoConfigurationImportSelector.class)` (a **DeferredImportSelector**, so it is processed *after* all your own `@Configuration` classes).
2. The selector reads candidate class names from every jar's `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` (Boot 2.7+; in Boot <= 2.6 it used the `EnableAutoConfiguration` key in `spring.factories`; Boot 3 dropped that).
3. It removes `exclude`/`excludeName`/`spring.autoconfigure.exclude` entries, then **filters** candidates cheaply using the generated `spring-autoconfigure-metadata.properties` (`@ConditionalOnClass` checks without loading the class).
4. Surviving classes are registered; their `@Conditional*` annotations are evaluated at bean-definition time:
   - `@ConditionalOnClass` / `@ConditionalOnMissingClass` - is a library on the classpath?
   - `@ConditionalOnMissingBean` - **back off if the user defined their own** bean (this is why your `@Bean` always wins).
   - `@ConditionalOnProperty`, `@ConditionalOnWebApplication`, `@ConditionalOnBean`, `@ConditionalOnResource`, `@ConditionalOnCloudPlatform`.
5. Ordering via `@AutoConfiguration(after = DataSourceAutoConfiguration.class)`.

See the decisions: run with `--debug` or `management` endpoint `conditions` -> "Positive matches / Negative matches".

```java
// Your own auto-configuration (e.g. a shared company starter)
@AutoConfiguration
@ConditionalOnClass(AuditClient.class)
@EnableConfigurationProperties(AuditProperties.class)
public class AuditAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean                       // user can override with own bean
    @ConditionalOnProperty(prefix = "audit", name = "enabled", havingValue = "true", matchIfMissing = true)
    AuditClient auditClient(AuditProperties p) { return new AuditClient(p.url(), p.timeout()); }
}
// src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
// com.acme.audit.AuditAutoConfiguration
```

## 10.2 What happens internally when you add `spring-boot-starter-web`?
A **starter** is just a dependency descriptor (no code): it transitively pulls
`spring-boot-starter` (core, logging, YAML), `spring-boot-starter-json` (Jackson), `spring-boot-starter-tomcat` (embedded Tomcat), `spring-web`, `spring-webmvc`.
With those classes now on the classpath, auto-configurations whose `@ConditionalOnClass` conditions are satisfied activate:
- `ServletWebServerFactoryAutoConfiguration` -> `TomcatServletWebServerFactory`
- `DispatcherServletAutoConfiguration` -> `DispatcherServlet` + registration
- `WebMvcAutoConfiguration` -> `RequestMappingHandlerMapping/Adapter`, view resolvers, static resources, message converters
- `HttpMessageConvertersAutoConfiguration` + `JacksonAutoConfiguration` -> `ObjectMapper` (+ `Jackson2ObjectMapperBuilder`)
- `ErrorMvcAutoConfiguration` -> `BasicErrorController` (`/error`), `server.error.*`
- `MultipartAutoConfiguration`, `HttpEncodingAutoConfiguration`.
`SpringApplication` deduces `WebApplicationType.SERVLET` (via `WebApplicationType.deduceFromClasspath()` checking for `DispatcherServlet` / `jakarta.servlet.Servlet`, absence of `DispatcherHandler` for WebFlux) and creates a web-aware context.

## 10.3 Why does Spring Boot prefer Convention over Configuration?
Sensible defaults remove boilerplate: you only declare what **deviates**. Examples: embedded Tomcat on 8080, `src/main/resources/application.yml`, `static/` + `templates/` folders, Hikari pool, Jackson ISO dates, Logback console logging, `/error` page, class-name -> bean-name defaults. Benefits: faster start, consistency across teams, fewer misconfigurations. Everything is overridable (property, `@Bean`, customizer beans such as `Jackson2ObjectMapperBuilderCustomizer`, `WebServerFactoryCustomizer`).

## 10.4 How does Spring Boot load `application.properties` internally?
- Boot 2.4+: **`ConfigDataEnvironmentPostProcessor`** (an `EnvironmentPostProcessor` registered via `spring.factories`) runs during `ApplicationEnvironmentPreparedEvent`, resolving `spring.config.location`, `spring.config.additional-location`, `spring.config.import`.
- Default search locations (later ones **override** earlier):
  1. `classpath:/`  2. `classpath:/config/`  3. `file:./`  4. `file:./config/`  5. `file:./config/*/`
- `PropertySourceLoader`s (`PropertiesPropertySourceLoader`, `YamlPropertySourceLoader`) convert files into `PropertySource`s, added to the `Environment`'s `MutablePropertySources` in precedence order.
- Binding to beans: `@ConfigurationProperties` / `@Value` -> `Binder` with **relaxed binding** (`my.dbUrl`, `my.db-url`, `MY_DB_URL` all map the same).

```java
@ConfigurationProperties(prefix = "app.payment")
@Validated
public record PaymentProps(@NotBlank String baseUrl,
                           @DefaultValue("2s") Duration timeout,
                           @DefaultValue("3") @Min(0) int retries) {}
// @ConfigurationPropertiesScan on the app class (or @EnableConfigurationProperties)
// APP_PAYMENT_BASE_URL=https://pay.internal   -> binds to baseUrl
```

## 10.5 What is the exact startup flow of a Spring Boot application?
`SpringApplication.run()` with the **events** (useful to name in interviews):
1. `new SpringApplication(...)`: deduce web type, load `ApplicationContextInitializer`s / `ApplicationListener`s (`spring.factories`), find main class.
2. `ApplicationStartingEvent` (earliest; logging system init).
3. Build `Environment` (config data, profiles) -> `ApplicationEnvironmentPreparedEvent`; bind `spring.main.*`; banner.
4. Create `ApplicationContext`; run initializers -> `ApplicationContextInitializedEvent`; load bean definitions of main class -> `ApplicationPreparedEvent`.
5. `context.refresh()`:
   `invokeBeanFactoryPostProcessors` (component scan, `@Configuration` parsing, auto-config import, `@Bean` definitions) -> `registerBeanPostProcessors` -> `onRefresh` (**create the web server**, e.g. Tomcat, no traffic yet) -> `finishBeanFactoryInitialization` (instantiate all non-lazy singletons) -> `finishRefresh` (**start web server connector**, `ContextRefreshedEvent`, `WebServerInitializedEvent`).
6. `ApplicationStartedEvent` + liveness = `CORRECT`.
7. `ApplicationRunner` / `CommandLineRunner` beans execute (ordered).
8. `ApplicationReadyEvent` + readiness = `ACCEPTING_TRAFFIC`.
On any failure: `ApplicationFailedEvent` + `FailureAnalyzer` prints the friendly "APPLICATION FAILED TO START / Action:" message.
```java
@Component
class StartupLogger {
    @EventListener(ApplicationReadyEvent.class)
    void ready() { log.info("Ready - now safe to take traffic"); }
}
```

## 10.6 `@ComponentScan` vs `@SpringBootApplication`
`@SpringBootApplication` = **`@SpringBootConfiguration`** (a `@Configuration`) + **`@EnableAutoConfiguration`** + **`@ComponentScan`** (with exclude filters `TypeExcludeFilter` and `AutoConfigurationExcludeFilter`, so scanning does not accidentally pick up auto-config classes or test slices).
`@ComponentScan` alone only registers stereotype-annotated classes (`@Component` family, `@Configuration`) under the scanned base package(s) - no auto-config. Default base package = the package of the annotated class, so place the main class at the **root package**; classes outside aren't discovered (`scanBasePackages` fixes that).
```java
@SpringBootApplication(scanBasePackages = {"com.acme.orders", "com.acme.shared"})
public class OrdersApp { }
```

## 10.7 How does Spring Boot detect embedded Tomcat automatically?
- `spring-boot-starter-web` -> `spring-boot-starter-tomcat` -> `tomcat-embed-core` on classpath.
- `ServletWebServerFactoryConfiguration.EmbeddedTomcat` is `@ConditionalOnClass({Servlet.class, Tomcat.class, UpgradeProtocol.class})` and `@ConditionalOnMissingBean(ServletWebServerFactory.class)` -> registers `TomcatServletWebServerFactory`.
- Jetty/Undertow versions have the same pattern (conditional on their classes). To switch: exclude `spring-boot-starter-tomcat` and add `spring-boot-starter-jetty`. If **no** servlet container class exists -> no web server (context type NONE) unless WebFlux/Netty.
- During `onRefresh()`, `ServletWebServerApplicationContext.createWebServer()` gets the factory bean, applies `WebServerFactoryCustomizer`s (`server.*` properties), builds and later starts the server.
```xml
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-web</artifactId>
  <exclusions><exclusion><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-tomcat</artifactId></exclusion></exclusions>
</dependency>
<dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-jetty</artifactId></dependency>
```
```java
@Bean WebServerFactoryCustomizer<TomcatServletWebServerFactory> tomcatTuning() {
    return f -> f.addConnectorCustomizers(c -> c.setProperty("maxKeepAliveRequests", "200"));
}
```

## 10.8 Two beans of the same type, no `@Qualifier`?
Injection by type finds 2 candidates -> Spring tries `@Primary`, then `@Priority` (highest), then **matches the injection point name (field/parameter name) to the bean name**. If still ambiguous -> `NoUniqueBeanDefinitionException: expected single matching bean but found 2`. (Details and code: [4.6](#46-primary-vs-qualifier-multiple-beans-of-the-same-type).) Injecting `List<T>`/`Map<String,T>` takes all and is never ambiguous.

## 10.9 How does Spring Boot load profile-specific configuration?
- Activate: `spring.profiles.active=prod` (property, env `SPRING_PROFILES_ACTIVE`, `--spring.profiles.active`, `SpringApplication.setAdditionalProfiles`).
- `ConfigDataEnvironment` loads `application.yml` first, then **`application-{profile}.yml/.properties`** from the same locations; profile files override the base file. Last active profile wins on conflicts.
- Multi-document files with `spring.config.activate.on-profile`; **profile groups**: `spring.profiles.group.prod=proddb,prodmq`; `spring.profiles.include` (cannot be set in profile-specific docs).
- Beans: `@Profile("prod")`, `@Profile("!prod")`.
```yaml
spring.application.name: orders
server.port: 8080
---
spring:
  config.activate.on-profile: dev
  datasource.url: jdbc:h2:mem:orders
---
spring:
  config.activate.on-profile: prod
  datasource.url: ${DB_URL}
logging.level.root: WARN
```

## 10.10 What is the role of `SpringFactoriesLoader`?
A Spring Framework utility (SPI-style) that reads **`META-INF/spring.factories`** from all jars on the classpath (key = interface/abstract class FQCN, value = comma-separated implementations) and instantiates them - the extension mechanism for things that must be discovered **before** the context exists:
`ApplicationContextInitializer`, `ApplicationListener`, `EnvironmentPostProcessor`, `FailureAnalyzer`, `SpringApplicationRunListener`, `BootstrapRegistryInitializer`, `PropertySourceLoader`, `ApplicationContextFactory`...
Boot 2.7/3.0 moved **auto-configuration** (and `@AutoConfiguration` registration) to the separate `.imports` file (`ImportCandidates`), but `spring.factories` is still used for these other hooks.
```properties
# META-INF/spring.factories
org.springframework.boot.env.EnvironmentPostProcessor=com.acme.config.VaultEnvironmentPostProcessor
org.springframework.context.ApplicationListener=com.acme.metrics.StartupTimerListener
```
```java
List<EnvironmentPostProcessor> eps = SpringFactoriesLoader.forDefaultResourceLocation(cl).load(EnvironmentPostProcessor.class);
```

## 10.11 How did Spring Boot remove XML configuration almost completely?
- **Java config**: `@Configuration` + `@Bean` replace `<bean>`; `@ComponentScan` + stereotype annotations replace `<context:component-scan>`; `@Autowired` / constructor injection replace `<property>`.
- **Auto-configuration + conditionals** replace boilerplate infra beans (DataSource, EntityManagerFactory, TransactionManager, ViewResolver).
- **`web.xml` replaced** by the embedded server and `ServletContextInitializer`/`@Bean` `FilterRegistrationBean` (Servlet 3.0 programmatic registration).
- **Properties/YAML + `@ConfigurationProperties`** replace `PropertyPlaceholderConfigurer` XML.
- Legacy XML is still importable: `@ImportResource("classpath:legacy-beans.xml")`.
```java
@Bean FilterRegistrationBean<CorrelationIdFilter> correlationFilter() {
    var reg = new FilterRegistrationBean<>(new CorrelationIdFilter());
    reg.addUrlPatterns("/api/*"); reg.setOrder(1); return reg;
}
```

## 10.12 `@RestController` vs `@Controller` internally
`@RestController` is meta-annotated with `@Controller` + `@ResponseBody`. In `RequestMappingHandlerAdapter`, the **return value handler** chosen differs: for `@ResponseBody` -> `RequestResponseBodyMethodProcessor` which uses `HttpMessageConverter`s (Jackson `MappingJackson2HttpMessageConverter`, content negotiation via `Accept`) to write the body directly. Without it -> `ViewNameMethodReturnValueHandler` treats the string as a **view name** -> `ViewResolver` -> render template. See [4.1](#41-controller-vs-restcontroller).

## 10.13 How does Spring Boot manage dependency versions automatically?
`spring-boot-starter-parent` inherits **`spring-boot-dependencies`**, a BOM (`<dependencyManagement>`) with tested, compatible versions of ~hundreds of libs (Jackson, Hibernate, Tomcat, Kafka client, Logback, Micrometer...). So you declare dependencies **without versions**. Without the parent, import the BOM; Gradle uses `io.spring.dependency-management` plugin or `platform()`. Override a managed version with its property (`<jackson-bom.version>`, `<postgresql.version>`) - but transitive combos then become your responsibility.
```xml
<dependencyManagement><dependencies><dependency>
  <groupId>org.springframework.boot</groupId><artifactId>spring-boot-dependencies</artifactId>
  <version>3.3.5</version><type>pom</type><scope>import</scope>
</dependency></dependencies></dependencyManagement>
<!-- then: <dependency>...jackson-databind</dependency> with no <version> -->
```
```groovy
// Gradle
implementation platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES)
```

## 10.14 Complete lifecycle of a Spring Bean
Order for a singleton:
1. `BeanDefinition` registered (scan/`@Bean`/import) -> `BeanFactoryPostProcessor`s modify definitions.
2. **Instantiate** (constructor; dependencies resolved first).
3. **Populate** properties (`@Autowired`/`@Value` field & setter injection).
4. `BeanNameAware`, `BeanFactoryAware`, `ApplicationContextAware` callbacks.
5. `BeanPostProcessor.postProcessBeforeInitialization` (**`@PostConstruct`** via `CommonAnnotationBeanPostProcessor`).
6. `InitializingBean.afterPropertiesSet()`.
7. Custom `@Bean(initMethod=...)`.
8. `BeanPostProcessor.postProcessAfterInitialization` -> **AOP proxy created** (`@Transactional`, `@Async`, `@Cacheable`).
9. Bean ready/in use. (Prototype beans: Spring stops here - no destroy callbacks.)
10. On context close: `@PreDestroy` -> `DisposableBean.destroy()` -> custom `destroyMethod`.
```java
@Component
class Demo implements BeanNameAware, InitializingBean, DisposableBean {
    Demo() { log.info("1 constructor"); }
    @Autowired void setDep(Dep d) { log.info("2 populate"); }
    public void setBeanName(String n) { log.info("3 aware {}", n); }
    @PostConstruct void pc() { log.info("4 @PostConstruct"); }
    public void afterPropertiesSet() { log.info("5 afterPropertiesSet"); }
    @PreDestroy void pd() { log.info("6 @PreDestroy"); }
    public void destroy() { log.info("7 destroy"); }
}
```
Singleton-in-prototype gotcha: inject `ObjectProvider<Proto>`; scope proxies for request/session beans. Lazy: `@Lazy` or `spring.main.lazy-initialization=true`.

## 10.15 How does Spring Boot handle externalized configuration?
Same code, different environments, no rebuild (12-factor). Sources (highest precedence first, simplified):
1. Test properties / `@SpringBootTest(properties=...)`
2. **Command-line args** (`--server.port=9000`)
3. `SPRING_APPLICATION_JSON`
4. JVM system properties (`-Dserver.port=9000`)
5. **OS environment variables** (`SERVER_PORT`)
6. Profile-specific files **outside** the jar -> `application.*` outside the jar
7. Profile-specific files **inside** the jar -> `application.*` inside the jar
8. `@PropertySource`
9. Defaults (`SpringApplication.setDefaultProperties`)
Plus `spring.config.import` (e.g., `configserver:`, `optional:file:/run/secrets/`, `vault://`), K8s ConfigMap/Secret mounted as files or env, `configtree:` for mounted secret dirs.
```yaml
spring.config.import: "optional:configtree:/run/secrets/"      # each file = one property
spring.datasource.password: ${db-password}                       # from /run/secrets/db-password
```
```bash
java -jar app.jar --spring.profiles.active=prod --server.port=9000
DB_URL=jdbc:postgresql://... java -jar app.jar
```

## 10.16 What if `application.yml` and `application.properties` both exist?
**Both are loaded** and merged. For the same key, **`.properties` wins over `.yml`** in the same location (properties are given higher priority). Non-overlapping keys from both apply. Keep one format per project to avoid confusion. Location precedence still applies (`file:./config/application.yml` beats `classpath:application.properties`).

## 10.17 How does Spring Boot integrate with Actuator internally?
- `spring-boot-starter-actuator` -> `spring-boot-actuator` (endpoint model) + `spring-boot-actuator-autoconfigure` (auto-configs) + Micrometer.
- Each endpoint is a bean annotated `@Endpoint(id="health")` with `@ReadOperation/@WriteOperation/@DeleteOperation`. `EndpointDiscoverer` finds them; technology-neutral model is exposed over **web** (`WebMvcEndpointHandlerMapping` under `/actuator`) and **JMX**.
- Exposure is controlled by `management.endpoints.web.exposure.include` (only `health` exposed over HTTP by default).
- `HealthEndpoint` aggregates `HealthIndicator` beans (DB, disk, Redis, Kafka auto-registered conditionally), plus liveness/readiness groups (`management.endpoint.health.probes.enabled`). Metrics via Micrometer `MeterRegistry` (Prometheus registry by classpath).
```java
@Component
class PaymentGatewayHealth implements HealthIndicator {
    public Health health() {
        return gateway.ping() ? Health.up().withDetail("latencyMs", gateway.lastLatency()).build()
                              : Health.down().withDetail("reason", "ping failed").build();
    }
}
@Component @Endpoint(id = "featureflags")
class FlagsEndpoint {
    @ReadOperation Map<String, Boolean> flags() { return flagService.all(); }
}
```
```yaml
management:
  endpoints.web.exposure.include: health,info,prometheus,metrics
  endpoint.health: { show-details: when-authorized, probes.enabled: true }
  server.port: 9090            # isolate from public traffic
```

## 10.18 `@Configuration` class vs normal class
`@Configuration` classes are meta-`@Component`s and are processed by `ConfigurationClassPostProcessor`; they are **enhanced with CGLIB** so that calling one `@Bean` method from another returns the **same singleton** instead of creating a new instance ("full mode"). A plain `@Component`/class with `@Bean` methods is "lite mode": no interception, inter-bean calls are plain Java calls (new object each). `@Configuration(proxyBeanMethods = false)` = lite for faster startup (use when beans don't call each other; Boot's own auto-configs do this).
```java
@Configuration
class Cfg {
    @Bean A a() { return new A(b()); }   // b() returns the container's singleton thanks to the CGLIB proxy
    @Bean B b() { return new B(); }
}
```
Config classes can't be `final` (needs subclassing) when `proxyBeanMethods=true`.

## 10.19 How does Spring Boot auto-create a `DataSource`?
`DataSourceAutoConfiguration` (`@ConditionalOnClass({DataSource.class, EmbeddedDatabaseType.class})`, `@ConditionalOnMissingBean(DataSource.class)`) + `DataSourceProperties` (`spring.datasource.*`):
1. Pick a pool by classpath, in order: **HikariCP** (default via starter-jdbc/jpa) -> Tomcat JDBC -> Commons DBCP2 -> Oracle UCP. Override with `spring.datasource.type`.
2. Infer driver class from the JDBC URL.
3. **No URL and an embedded DB on classpath (H2/HSQL/Derby)** -> auto-create in-memory DB (surprise in prod! missing `spring.datasource.url` silently uses H2; if no embedded DB exists you get "Failed to determine a suitable driver class").
4. Hikari-specific tuning under `spring.datasource.hikari.*`. Dependent auto-configs: `JdbcTemplateAutoConfiguration`, `HibernateJpaAutoConfiguration`, `DataSourceTransactionManagerAutoConfiguration`, Flyway/Liquibase init.
```yaml
spring.datasource:
  url: jdbc:postgresql://pg:5432/orders
  username: ${DB_USER}
  password: ${DB_PASS}
  hikari: { maximum-pool-size: 20, connection-timeout: 3000, leak-detection-threshold: 20000 }
```
```java
// Multiple DataSources -> auto-config backs off; define explicitly and mark one @Primary
@Bean @Primary @ConfigurationProperties("app.datasource.orders")
DataSource ordersDs() { return DataSourceBuilder.create().build(); }
@Bean @ConfigurationProperties("app.datasource.audit")
DataSource auditDs()  { return DataSourceBuilder.create().build(); }
```

## 10.20 Real use of `CommandLineRunner`
Runs once **after the context is refreshed, before `ApplicationReadyEvent`**, receiving raw `String... args` (`ApplicationRunner` gets parsed `ApplicationArguments`: `--opt=val` options vs non-option args). Use for: seeding reference data, cache warm-up, startup validation/smoke checks, registering with a service registry, and **one-shot CLI/batch jobs** (`spring.main.web-application-type=none`, then exit). Multiple runners ordered with `@Order`. Caveats: slow runners delay readiness; an exception **fails startup** (exit code 1); not for long-running loops - use scheduler/listener threads.
```java
@Component @Order(1)
class SeedData implements CommandLineRunner {
    private final CountryRepo repo;
    SeedData(CountryRepo repo) { this.repo = repo; }
    @Override public void run(String... args) {
        if (repo.count() == 0) repo.saveAll(CountryLoader.load());
    }
}
// Batch job pattern
@SpringBootApplication
public class MigrationJob {
    public static void main(String[] a) { System.exit(SpringApplication.exit(SpringApplication.run(MigrationJob.class, a))); }
    @Bean ApplicationRunner run(Migrator m) { return args -> m.migrate(args.containsOption("dry-run")); }
}
```

## 10.21 How does Spring Boot handle exception translation?
- **Data layer**: `PersistenceExceptionTranslationPostProcessor` (auto-registered by Boot) proxies `@Repository` beans and converts vendor/JPA exceptions (`SQLException`, `PersistenceException`, Hibernate `ConstraintViolationException`) into Spring's unchecked **`DataAccessException`** hierarchy (`DuplicateKeyException`, `DataIntegrityViolationException`, `CannotAcquireLockException`, `OptimisticLockingFailureException`, `QueryTimeoutException`...) so the service layer is independent of JPA/JDBC vendor. Spring Data repositories get it automatically.
- **Web layer**: `HandlerExceptionResolver` chain: `ExceptionHandlerExceptionResolver` (`@ExceptionHandler`/`@ControllerAdvice`) -> `ResponseStatusExceptionResolver` (`@ResponseStatus`, `ResponseStatusException`) -> `DefaultHandlerExceptionResolver` (framework exceptions -> 4xx); unresolved -> container error -> `BasicErrorController` (`/error`) JSON. See [4.9](#49-global-exception-handling-controlleradvice--exceptionhandler).
```java
@Service
class UserService {
    User register(User u) {
        try { return repo.saveAndFlush(u); }
        catch (DataIntegrityViolationException e) { throw new EmailAlreadyUsedException(u.email(), e); }   // translate to domain exception
    }
}
@ResponseStatus(HttpStatus.CONFLICT) class EmailAlreadyUsedException extends RuntimeException {...}
```
Note: flush/commit-time errors may only surface at commit (outside your try/catch) - use `saveAndFlush` when you must catch them.

## 10.22 `@EnableAutoConfiguration` vs `@Import`
- `@Import` - Spring Framework: explicitly imports `@Configuration` classes, `ImportSelector`s, `ImportBeanDefinitionRegistrar`s or plain components. Static: you name what to load.
- `@EnableAutoConfiguration` - Boot: is itself `@Import(AutoConfigurationImportSelector.class)` + `@AutoConfigurationPackage` (records the base package for JPA entity/repository scanning). The selector **dynamically** computes candidates from `.imports` files, applies exclusions and conditions, and is **deferred** (runs after user configs so `@ConditionalOnMissingBean` can see user beans).
- All `@EnableXyz` annotations (`@EnableScheduling`, `@EnableAsync`, `@EnableCaching`) work through the same `@Import` mechanism.
```java
@Configuration
@Import({SecurityConfig.class, KafkaConfig.class})
class ImportsExample {}

@Retention(RUNTIME) @Import(MyFeatureSelector.class)
@interface EnableMyFeature {}
class MyFeatureSelector implements ImportSelector {
    public String[] selectImports(AnnotationMetadata md) { return new String[]{ MyFeatureConfig.class.getName() }; }
}
```

## 10.23 What happens when you exclude an auto-configuration class?
It is removed from the candidate list **before** its conditions are evaluated -> none of its beans are registered; other auto-configs that depend on those beans back off through their own conditions (e.g., exclude `DataSourceAutoConfiguration` -> `JdbcTemplateAutoConfiguration` and `HibernateJpaAutoConfiguration` don't activate; if your code injects a `DataSource` -> `NoSuchBeanDefinitionException`).
Ways: `@SpringBootApplication(exclude = X.class)` (class must be on classpath, else compile error -> use `excludeName`), `spring.autoconfigure.exclude=...`. Excluding a class that isn't actually an auto-configuration fails with `IllegalStateException: The following classes could not be excluded because they are not auto-configuration classes`. Prefer **conditional properties** (`spring.main.web-application-type=none`, `spring.kafka.listener.auto-startup=false`) to excluding where possible.
```java
@SpringBootApplication(exclude = { DataSourceAutoConfiguration.class, SecurityAutoConfiguration.class })
public class StatelessGatewayApp {}
```

## 10.24 Why is Spring Boot perfect for microservices?
Standalone runnable artifact (embedded server, `java -jar`), fast bootstrap with starters, externalized config + profiles, production endpoints (health/metrics/tracing), first-class ecosystem (Spring Cloud Gateway/OpenFeign/Config/LoadBalancer, Resilience4j, Kafka, Micrometer/OpenTelemetry), container support (layered jars, buildpacks `bootBuildImage`, graceful shutdown, probes), testing slices (`@WebMvcTest`, `@DataJpaTest`, Testcontainers `@ServiceConnection`), GraalVM native + virtual threads for density. Caveat: not magic - you still own service boundaries, data ownership, resilience and observability.

## 10.25 Fat JAR vs normal JAR
- **Normal JAR**: only your compiled classes/resources; needs a classpath with all dependencies supplied separately.
- **Fat (executable/uber) JAR** (`spring-boot-maven-plugin repackage`): your classes in `BOOT-INF/classes`, dependencies as **nested jars** in `BOOT-INF/lib`, Spring's loader (`org.springframework.boot.loader.launch.JarLauncher`) as `Main-Class`, your app as `Start-Class`; the custom loader builds a classloader that reads nested jars (plain Java can't load jars-inside-jars). Run: `java -jar app.jar`. Differs from a "shaded" jar (which unpacks and merges classes, risk of resource/service-file clashes).
- Docker: use **layered jars** (`java -Djarmode=layertools -jar app.jar extract`) so dependency layers are cached and only the small app layer changes per build.
```dockerfile
FROM eclipse-temurin:21-jre AS build
WORKDIR /app
COPY target/app.jar app.jar
RUN java -Djarmode=layertools -jar app.jar extract

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/dependencies/ ./
COPY --from=build /app/spring-boot-loader/ ./
COPY --from=build /app/snapshot-dependencies/ ./
COPY --from=build /app/application/ ./
ENTRYPOINT ["java","-XX:MaxRAMPercentage=75","org.springframework.boot.loader.launch.JarLauncher"]
```

## 10.26 How does Spring Boot handle logging by default?
- `spring-boot-starter-logging`: **SLF4J** facade + **Logback** implementation, with bridges (`jul-to-slf4j`, `log4j-to-slf4j`, `jcl-over-slf4j`) so all libraries log into one backend.
- `LoggingApplicationListener` initializes the `LoggingSystem` very early (on `ApplicationStartingEvent`, reconfigured when the `Environment` is ready). Default: console, INFO level, colored pattern with PID/thread/logger.
- Config: `logging.level.com.acme=DEBUG`, `logging.file.name`, `logging.pattern.*`, rolling via `logging.logback.rollingpolicy.*`; custom `logback-spring.xml` (use the `-spring` suffix to get `<springProfile>`/`<springProperty>`). Runtime change: Actuator `/actuator/loggers`. Groups (`logging.group.db=org.hibernate.SQL,...`). Switch to Log4j2 by excluding starter-logging and adding `spring-boot-starter-log4j2`.
```xml
<!-- logback-spring.xml : JSON logs in prod, readable in dev -->
<configuration>
  <springProfile name="prod">
    <appender name="JSON" class="ch.qos.logback.core.ConsoleAppender">
      <encoder class="net.logstash.logback.encoder.LogstashEncoder"/>
    </appender>
    <root level="INFO"><appender-ref ref="JSON"/></root>
  </springProfile>
  <springProfile name="!prod"><include resource="org/springframework/boot/logging/logback/base.xml"/></springProfile>
</configuration>
```
Boot 3.4+ also supports built-in structured logging: `logging.structured.format.console=ecs`.
Production tips: log to stdout (12-factor), correlation IDs via MDC, use parameterized logging `log.info("x {}", v)`, wrap in `AsyncAppender` for hot paths, never log secrets/PII.

## 10.27 How does Spring Boot decide the server port (priority)?
`server.port` is just a property, so the standard precedence applies (highest wins): **command line `--server.port`** > `SPRING_APPLICATION_JSON` > **system property `-Dserver.port`** > **env var `SERVER_PORT`** > profile-specific file outside jar > `application.properties/yml` outside jar > profile-specific inside jar > `application.properties/yml` inside jar > default **8080**. `server.port=0` picks a random free port (tests: `@LocalServerPort`); `-1` disables the HTTP listener. Actuator can run on separate `management.server.port`. Programmatic: `WebServerFactoryCustomizer`.
```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApiIT { @LocalServerPort int port; }
```

## 10.28 What happens internally when you hit a REST endpoint?
`GET /api/v1/orders/42`:
1. **Tomcat** Connector (NIO) accepts the socket; parses HTTP; a worker thread (`http-nio-8080-exec-N`) takes the request.
2. **Servlet filter chain**: `CharacterEncodingFilter`, `ForwardedHeaderFilter`, observation/metrics filter, **Spring Security `FilterChainProxy`** (authN/authZ), your `OncePerRequestFilter`s.
3. **`DispatcherServlet.doDispatch`**:
   1. `HandlerMapping` (`RequestMappingHandlerMapping`) -> finds `HandlerMethod` -> builds `HandlerExecutionChain` (+ interceptors).
   2. Interceptors `preHandle`.
   3. `HandlerAdapter` (`RequestMappingHandlerAdapter`): **argument resolvers** (`@PathVariable`, `@RequestBody` -> `HttpMessageConverter` Jackson deserialization, `@Valid` validation), **`@InitBinder`** conversion.
   4. **AOP proxies** on the controller/service (`@Transactional`, security, cache) -> your method runs (DB via Hikari connection).
   5. **Return value handler**: `RequestResponseBodyMethodProcessor` negotiates content type & serializes with Jackson (or ViewResolver for `@Controller` returns).
   6. Interceptors `postHandle`; exceptions -> `HandlerExceptionResolver`s (`@ControllerAdvice`).
   7. `afterCompletion`.
4. Response flows back through the filters; Tomcat writes bytes and returns the thread to the pool (keep-alive keeps socket). Metrics (`http.server.requests`) and access logs recorded.
Why it matters: **one thread per request** (platform threads) -> thread pool size (`server.tomcat.threads.max=200`) + blocking calls cap throughput; virtual threads (`spring.threads.virtual.enabled=true`) lift that for IO-bound work.

## 10.29 Why is Spring Boot preferred for cloud-native apps?
Aligns with **12-factor**: config in env, stateless processes, port binding via embedded server, logs to stdout, disposability (fast start + **graceful shutdown**), dev/prod parity (profiles, Testcontainers). Concrete features: Actuator liveness/readiness probes for Kubernetes, Micrometer metrics (Prometheus) + OpenTelemetry tracing, ConfigMap/Secret integration (`configtree`, Spring Cloud Kubernetes), service discovery/LB abstraction, Resilience4j, Buildpacks/OCI images, **AOT + GraalVM native** (ms startup, small memory) and **CRaC**, virtual threads, container-aware JVM (`MaxRAMPercentage`).
```yaml
server.shutdown: graceful
spring.lifecycle.timeout-per-shutdown-phase: 30s
management.endpoint.health.probes.enabled: true
management.tracing.sampling.probability: 0.1
```

## 10.30 Most common Spring Boot performance mistakes
| Mistake | Fix |
|---|---|
| **Open-in-view left on** (DB connection held for entire request) | `spring.jpa.open-in-view=false`, DTOs |
| **N+1 queries**, `findAll()` of big tables, EAGER fetches | `JOIN FETCH`/`@EntityGraph`/`@BatchSize`, projections, pagination |
| IDENTITY ids + `saveAll` (no batching) | SEQUENCE + `hibernate.jdbc.batch_size` |
| Default/huge Hikari pool; connection held during remote calls | size pool small, shorten transactions, no HTTP inside tx |
| Blocking IO on Tomcat threads w/o timeouts | timeouts everywhere, bulkheads, virtual threads |
| Wide `@Transactional` scope (whole workflow) | narrow to DB work; `readOnly=true` for reads |
| `new RestTemplate()` / HTTP client per call; no connection pooling/keep-alive | single shared `RestClient`/`WebClient` bean with pooled client |
| Missing/ineffective caching (`@Cacheable` self-invocation, no TTL) | Caffeine/Redis with TTL; call through proxy |
| DEBUG/TRACE logging or `show-sql` in prod; synchronous heavy logging | INFO, async appender, sampling |
| Unbounded `@Async`/executors (unbounded queue) | bounded `ThreadPoolTaskExecutor`, rejection policy |
| Heavy work in `@PostConstruct`/runners (slow startup -> probe kills) | async warm-up, `startupProbe`, lazy init |
| Over-broad component scan / unused starters/auto-configs / DevTools in prod | trim dependencies, `exclude`, remove devtools |
| Serializing huge/entity graphs with Jackson (lazy proxies, cycles) | DTOs, `@JsonIgnore`, pagination, streaming |
| High-cardinality Micrometer tags (userId/URL with ids) | tag by route template, bounded values |
| Default JVM in containers (heap > limit, wrong GC, CPU throttling) | `-XX:MaxRAMPercentage`, right CPU requests/limits, GC logs |
| No indexes / unverified queries | `EXPLAIN ANALYZE`, slow query log |
| Large synchronous responses/uploads in memory | streaming (`StreamingResponseBody`), pre-signed URLs |
Diagnose with: Actuator metrics, JFR, async-profiler, thread dumps, `hibernate.generate_statistics`, tracing.

---

# 11. One-line Cheat Sheet

| Topic | One-liner |
|---|---|
| HashMap | array + list/tree buckets; index = `(n-1) & (h ^ h>>>16)`; treeify at 8 (cap>=64); resize at 0.75 |
| ConcurrentHashMap | CAS + per-bucket `synchronized`, lock-free reads, no nulls |
| volatile | visibility + ordering, **not** atomicity |
| DCL singleton | needs `volatile` to stop publishing a half-built object; enum singleton beats reflection |
| ThreadPool w/ unbounded queue | never grows past core size |
| Virtual threads | JVM-scheduled, cheap, for blocking IO; watch pinning |
| Deadlock fix | consistent lock ordering / `tryLock` timeout; prove with thread dump |
| `@Transactional` | proxy-based; self-invocation & private bypass; checked ex = no rollback by default; swallowed ex = commit |
| `@Value` null in ctor | injected after construction |
| Circular dependency | prohibited since Boot 2.6 |
| saveAll slow | IDENTITY kills batching -> SEQUENCE + `batch_size` |
| LazyInit | load in service (fetch join/DTO), disable OSIV |
| Lost update | `@Version` / `FOR UPDATE` / atomic UPDATE |
| Last item purchase | conditional `UPDATE ... WHERE stock >= qty` |
| Idempotency | key + unique constraint + stored response |
| Kafka dups | dedupe table in same tx as effect; manual ack after processing |
| Kafka partitions added | `hash % N` changes -> ordering breaks |
| Redis writes fail | `maxmemory-policy noeviction` |
| Redis node 100% CPU | hot key/slot |
| Pods 5->20 DB rejects | pods x pool > `max_connections` -> PgBouncer / smaller pools |
| JWT after logout | stateless; short TTL + refresh rotation + denylist |
| 90s startup + restarts | add `startupProbe`, fix slow init |
| `Long ==` | cache -128..127 |
| `Stream.toList()` | unmodifiable |
| try-with-resources | body exception wins, close exception suppressed |
| Cross join 10x20 | 200 rows; after deleting table1 -> 0 |
| Auto-config selection | `.imports` file -> exclusions -> `@Conditional*` (user `@Bean` wins via `OnMissingBean`) |
| `@SpringBootApplication` | `@SpringBootConfiguration` + `@EnableAutoConfiguration` + `@ComponentScan` |
| `.properties` vs `.yml` | both load; `.properties` wins on same key/location |
| Port precedence | CLI arg > `-D` > env `SERVER_PORT` > files > 8080 |
| `@Configuration` | CGLIB-proxied so `@Bean` calls return singletons; `proxyBeanMethods=false` to skip |
| Fat JAR | `BOOT-INF/lib` nested jars + `JarLauncher`; use layered jars for Docker |
| Missing `spring.datasource.url` | silently falls back to embedded H2 if on classpath |
