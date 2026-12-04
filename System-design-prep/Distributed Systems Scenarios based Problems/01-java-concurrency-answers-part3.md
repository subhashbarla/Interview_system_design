# 01 — Answers, Part 3: Modern Java & Concurrency (J21–J30)

Staff-level reference answers for `01-java-concurrency-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## J21 — Cut the memory bill by 20% without changing code

### The 60-second answer

Neither proposal is a plan. Compact object headers (`-XX:+UseCompactObjectHeaders`, a product flag in JDK 25 but off by default) shrink every object header from 12 bytes to 8, which typically removes 10–20% of the *live set* — but the bill is paid on container memory *requests*, of which the heap is only part, and the saving only becomes money if I then lower `-Xmx` and the pod request. So compact headers alone deliver roughly 5–10% of the bill. The rest comes from right-sizing services whose heap is far larger than their live set needs, which is the opposite of a blanket 20% cut: a blanket cut takes the same share from the service with 3x headroom and from the service already at its limit, and the second one goes into GC thrash or `OutOfMemoryError`. The plan: measure live set and object-size distribution per service, enable compact headers through canaries with GC and latency guardrails, then resize each heap from its own measured live set, and report the result as GiB of requests removed and nodes released. I refuse the blanket cut, and I refuse to claim a saving that is still sitting in an unchanged `-Xmx`.

### Mechanism from first principles

**What the header costs.** Every Java object starts with a header. On a 64-bit HotSpot with compressed class pointers (the default) it is 12 bytes: an 8-byte mark word plus a 4-byte class word. Objects are aligned to 8 bytes, so the size of an object is `align8(header + fields)`.

```
Today (12 bytes)
  mark word, 64 bits:  [ unused 25 | identity hash 31 | unused 1 | GC age 4 | tag 2 ]
  class word, 32 bits: [ compressed class pointer 32 ]

Compact (8 bytes, JEP 450 / JEP 519)
  one word, 64 bits:   [ compressed class pointer 22 | identity hash 31 | Valhalla 4 | GC age 4 | self-fwd 1 | tag 2 ]
```

**The saving is quantised.** Removing 4 bytes from the header saves either 0 or 8 bytes per object, never 4, because of 8-byte alignment. Whether a class benefits depends on where its field bytes land:

| Class (compressed oops) | Field bytes | Size today | Size compact | Saved |
|---|---|---|---|---|
| `Integer` | 4 | 16 | 16 | 0 |
| `Long`, `Double` | 8 | 24 | 16 | 8 (33%) |
| `HashMap.Node`, `ConcurrentHashMap.Node` (hash + 3 refs) | 16 | 32 | 24 | 8 (25%) |
| `LinkedHashMap.Entry` | 24 | 40 | 32 | 8 (20%) |
| `String` (ref + int + 2 bytes) | 10 | 24 | 24 | 0 |
| DTO with 2 references | 8 | 24 | 16 | 8 (33%) |
| DTO with 3 references | 12 | 24 | 24 | 0 |
| `ArrayList` (modCount, size, ref) | 12 | 24 | 24 | 0 |
| `byte[n]` (header + 4-byte length) | n | align8(16+n) | align8(12+n) | 0 or 8, average 4 |

So the honest expectation is about 4 bytes per object averaged over a mixed heap. JEP 450 states that many workloads have an average object size of 32–64 bytes and that early adopters saw live data fall by 10–20%; 4 bytes out of 32–64 is 6–12%, and heaps dominated by map nodes and boxed `Long`s do better.

**Applying it to the scenario.** "35–45% of live objects are under 32 bytes" is a count, not a byte share. Take a service with a 2 GB live set and a 48-byte average object: about 42 million objects. Forty percent of them (17 million) are 16- or 24-byte objects; the 24-byte ones become 16, the 16-byte ones stay 16. If half of all objects save 8 bytes, that is 21 million x 8 = 168 MB, or 8% of the live set. That is the number I would put in the proposal, with a range of 8–15% to be confirmed per service — not 20%.

**From live set to bill.** A typical pod: 4 GiB request, 3 GiB max heap, about 1 GiB of non-heap (metaspace, code cache, thread stacks, direct buffers, GC structures — see J16). A 10% smaller live set lets the heap drop by about 300 MB, which is 7% of the pod. Across 500 services the header change therefore buys roughly 5–10% of the bill. The remaining 10–15% has to come from services that are simply oversized, and those are found by measurement, not by decree.

**Why fewer bytes is also less CPU.** A smaller live set means fewer young collections (objects fill Eden more slowly), less marking work, and better cache density. JEP 519 reports SPECjbb2015 using 22% less heap and 8% less CPU time in one setting, and 15% fewer collections with G1 and Parallel in another. If I do not shrink the heap, I get this CPU benefit instead of the memory benefit. I cannot fully have both.

### Diagnosis

Measure before enabling anything. In order:

1. **Live set per service**, the only number that determines how small a heap can be. Micrometer exposes `jvm_gc_live_data_size_bytes` (old-generation occupancy after a major collection) and `jvm_gc_max_data_size_bytes`. Take the maximum over 28 days so month-end and peak traffic are included.

```promql
max_over_time(jvm_gc_live_data_size_bytes{application="pricing"}[28d])
  / on(pod) jvm_gc_max_data_size_bytes{application="pricing"}
```

A ratio of 0.25 means the heap is four times the live set: an oversized service. A ratio of 0.7 means it is already tight.

2. **Object-size distribution**, to predict the header saving.

```bash
jcmd <pid> GC.class_histogram | head -40     # live objects only; triggers a full GC, use on a canary
```

Columns are instance count, bytes and class name. Divide bytes by instances to get the per-instance size and apply the table above: classes at 24, 32, 40 bytes whose field bytes are a multiple of 8 lose 8 bytes; classes whose field bytes end 4 short of a boundary lose nothing.

3. **Exact layouts**, when a class matters. JOL (Java Object Layout) prints offsets; run it with and without the flag. Use a JOL release that understands compact headers (verify for your version).

```bash
java -XX:+UseCompactObjectHeaders -jar jol-cli.jar internals java.util.HashMap\$Node
```

4. **Confirm the flag took effect.** The JVM disables compact headers when a prerequisite is missing rather than failing to start.

```bash
jcmd <pid> VM.flags | tr ' ' '\n' | grep -E 'UseCompactObjectHeaders|UseCompressedClassPointers'
```

5. **Whole-process view**: `jcmd <pid> VM.native_memory summary` (requires `-XX:NativeMemoryTracking=summary`) for non-heap, and `container_memory_working_set_bytes` against the request for what the scheduler actually bills.

6. **GC health baseline** for the guardrails: GC pause p99, GC CPU share (`jvm_gc_pause_seconds_sum` rate divided by wall time), allocation rate, and request p99.

### Fix

**Immediate (weeks 1–3): pilot the flag on a representative set.** Pick about ten services covering G1 and ZGC, small and large heaps, and at least one heavy user of agents and off-heap libraries. Run canary pods next to control pods on the same traffic.

```yaml
env:
  - name: JAVA_TOOL_OPTIONS
    value: "-XX:+UseCompactObjectHeaders -Xlog:gc*:file=/var/log/gc.log:time,uptime:filecount=5,filesize=20m"
```

Compare canary against control for a full week: live set, GC count and pause, CPU per request, p99. At this stage `-Xmx` is unchanged, so the only visible effects are a lower live set and fewer collections.

**Durable (weeks 3–12): right-size from measured live set, service by service.**

```
live      = max over 28 days of live set after major GC (measured with compact headers on)
heap      = live x F          F = 1.5–2.0 for G1; 2–3 for ZGC (concurrent collectors need headroom, J15)
non_heap  = metaspace + code cache + thread stacks + direct memory + GC overhead + malloc slack (measured, J16)
request   = heap + non_heap + 10% safety margin
```

Roll out in tiers: lowest-risk and most-oversized services first, each change a normal deploy with automatic rollback on guardrail breach (GC CPU above 5%, pause p99 up more than 20%, any Full GC or `Allocation Stall`, request p99 regression). Cap each step at a 15–20% reduction and wait a full traffic cycle before the next step.

Classify the fleet from the live-set ratio so the effort goes where the money is:

| Tier | Live set / max heap (28-day max) | Action | Expected pod saving |
|---|---|---|---|
| Oversized | below 0.35 | Compact headers, then resize heap to 2x live set | 30–50% |
| Normal | 0.35–0.60 | Compact headers, then reduce heap by the measured live-set drop | 5–10% |
| Tight | above 0.60 | Compact headers only; keep the heap, take the GC CPU benefit | 0% memory, lower CPU |
| Non-heap dominated (heap under half of working set) | any | Fix thread counts, metaspace, direct memory, malloc arenas first (J16) | varies |

The 20% target is a fleet total, reached by a weighted mix of these tiers, not a per-service quota.

**What I refuse.**

- A fleet-wide `-Xmx` cut by percentage. It ignores the only variable that matters.
- Counting the saving before requests are lowered and the cluster has actually consolidated nodes.
- Switching collectors to "save memory" without a model. ZGC does not use compressed object pointers and wants more headroom; it usually costs footprint.
- Enabling the flag on a service I cannot canary (no owner, no load test, no dashboards) until the fleet data makes it boring.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Compact headers, heap unchanged | Fewer GCs, less CPU, better locality | No memory saving at all | Latency- or CPU-constrained services |
| Compact headers, then shrink heap | 5–10% of pod memory | Same GC behaviour as before, plus rollout effort | Default for the cost goal |
| Right-size from live set | Largest saving on oversized services (often 30–50% of that pod) | Needs 4 weeks of data and per-service judgement | Any service with heap more than 2.5x live set |
| Blanket −20% heap | Fast, simple to announce | Outages in tight services, GC CPU growth eats the saving | Never |
| String deduplication | Removes duplicate `byte[]` behind equal strings | Background CPU; gain is workload-dependent | Histogram shows `byte[]` and `String` dominating with repeated values |
| Collector change | Serial/Parallel have the smallest native overhead | Longer pauses; ZGC the reverse | Tiny heaps and batch jobs (J19) |

### How the fix itself can fail

- **Silent non-activation.** A prerequisite is off (for example `-XX:-UseCompressedClassPointers`, set years ago by someone) and the JVM runs with the old layout. Guardrail: export the effective flag as a metric label and alert on mismatch.
- **Libraries with hard-coded layout assumptions.** Code that uses `Unsafe` with a literal array base offset of 16, or agents that read headers, break when the `byte[]` base offset moves. Correct code asks `Unsafe.arrayBaseOffset`. Guardrail: grep dependencies for `Unsafe` use, and include serialization and off-heap libraries in the pilot.
- **Archive mismatch.** Class-data-sharing and ahead-of-time cache archives embed object layout. An archive built without the flag should be rejected at startup when the flag is on, which costs startup time rather than correctness. Regenerate archives with the same flags and check `-Xlog:cds` (verify the exact behaviour for your build).
- **Shrinking past the cliff.** GC cost is non-linear in headroom: going from 2.0x to 1.3x live set can multiply GC CPU. Guardrail: stepwise reduction with GC CPU and pause alerts, and a floor of 1.5x for G1.
- **Savings that never reach the invoice.** Lower requests only save money when nodes are removed. Guardrail: track node count and allocated-versus-requested memory at cluster level, and involve whoever owns the autoscaler and node pools.
- **Live set grows later.** A right-sized heap has less slack for organic growth. Guardrail: alert when live set exceeds 65% of max heap for a day.

### Follow-ups

**1.** Today the header is a 64-bit mark word (31-bit identity hash, 4 GC age bits, 2 tag bits used for locking and GC state, the rest unused) followed by a class word: 32 bits with compressed class pointers, 64 without. That is 12 or 16 bytes; arrays add a 4-byte length. The mark word can be overwritten by a pointer to a monitor or by a GC forwarding pointer, with the original displaced elsewhere. The compact layout merges both into one 64-bit word: a 22-bit compressed class pointer, the same 31-bit hash, 4 bits reserved for Project Valhalla, 4 age bits, a self-forwarded bit and 2 tag bits. Because the class pointer now lives in the word that locking and GC used to overwrite, those subsystems changed: locking no longer displaces the header, a failed evacuation sets the self-forwarded bit instead of installing a self-pointer, and sliding (full) collections use a compact forwarding encoding. Fields and array lengths are encoded as before.

**2.** From JEP 450: compressed class pointers are required and their width drops to 22 bits, so the limit is about four million loaded classes; legacy stack locking is incompatible (the JVM disables compact headers if it is selected); with collectors other than ZGC, heaps above 8 TB disable it; and in JDK 24 it was disabled when JVMCI was enabled, because JVMCI on x64 did not support the layout — verify the JDK 25 status if you run Graal as the JIT. The JEP's own performance goal is no more than 5% throughput or latency overhead and only in infrequent cases; decoding the class pointer is a little more work. The practical risks are the ones in the failure list: tools and libraries that assume the old layout, archives built with different flags, and the fact that this is a young code path touching the GCs, JITs and locking. JEP 519 cites the full JDK test suite at Oracle and production use across hundreds of services at Amazon. That is enough to pilot widely, not enough to skip canaries. It remains off by default in JDK 25; a later JEP (534) proposes changing the default — verify its target release.

**3.** Compressed ordinary object pointers ("oops"): below roughly 32 GB of heap, references are 4 bytes; at or above it they are 8, so a 34 GB heap can hold less than a 31 GB one. Any service configured between 32 and about 45 GB should be tested at 31 GB. `-XX:ObjectAlignmentInBytes=16` extends compressed oops to 64 GB but wastes alignment and blunts the header saving. String deduplication (`-XX:+UseStringDeduplication`, available for all main collectors in current JDKs) makes equal strings share one backing array; it pays off only where duplicates are common, and costs concurrent CPU. Collector choice: Serial and Parallel carry the least native overhead; G1 adds remembered sets, a card table and mark bitmaps (a few percent of heap); ZGC uses uncompressed references and needs more free headroom. Heap sizing policy: `-Xms` equal to `-Xmx` gives predictability and no elasticity; letting the heap shrink (G1 periodic collections, ZGC uncommit) only saves money on platforms that bill on usage, and Kubernetes bills on requests. Outside the heap: thread count times stack size, metaspace, code cache reservation, direct buffer limits and malloc arena retention (J16) are often 25–40% of a small pod and are frequently the cheaper win in the 900-small-services class (J19).

**4.** Because the distance between heap size and live set is different in every service. A service with a 1 GB live set in a 4 GB heap loses nothing from a 20% cut; one with 2.6 GB live in 3 GB goes from tight to non-viable: collections become back-to-back, G1 hits evacuation failure and Full GC (J14), ZGC stalls allocations (J15), and GC CPU can rise by more than the memory saved is worth. The effect is also delayed — the failure appears at the next traffic peak, not at deploy time, so it looks like a later incident. Right-sizing means: take 28-day maximum live set, multiply by a collector-specific headroom factor, add measured non-heap, set the request to that, and reduce in steps with guardrails. The result is uneven by design: some services shrink 50%, some do not move, a few need more.

**5.** Prove it with paired canaries first: same build, same traffic, flag on versus off, and compare live set, GC count, GC CPU, CPU per request and p99 over at least a week. Then prove it financially: sum of memory requests before and after, converted to GiB-months and to nodes released, reported per tier. Catch regressions with standing alerts rather than a one-off review: live set as a fraction of max heap, GC CPU share, any Full GC or allocation stall, container working set as a fraction of limit, kernel OOM kills, and a check that the effective flag matches the intended one. Keep a per-service override so one bad interaction can be excluded without rolling back the fleet, and re-run the live-set report quarterly because services drift.

### What a weak answer misses

- The saving per object is 0 or 8 bytes, so `Integer`, `String` and three-reference objects gain nothing; "35–45% of objects are small" does not translate to 35–45% saved.
- Enabling the flag saves no money until `-Xmx` and the pod request are lowered and nodes are actually removed.
- Heap is only part of container memory; a 15% live-set reduction is well under 15% of the bill.
- GC cost is non-linear in headroom, and the damage from a blanket cut shows up at the next peak, not at deploy.
- The JVM can silently run without the feature when a prerequisite is off.

Related: J14 (G1 failure chain when headroom is gone), J15 (ZGC headroom), J16 (non-heap budget), J19 (collector choice per workload), J20 (CPU limits and GC threads), J40 (fleet rollout mechanics).

---

## J22 — The lock-free stack that loses nodes

### The 60-second answer

This is the ABA problem. `compareAndSet(expected, new)` checks only that the head *reference* is the same as it was, not that the stack is the same. A popping thread reads `head = A` and `A.next = B`, is descheduled, and meanwhile other threads pop A, pop B and push A back. The head is A again, the compare succeeds, and the stale `B` is installed as head even though B is checked out to someone else. The next pop hands B to a second caller: two owners, corrupted data. In garbage-collected Java this normally cannot happen, because a node that a thread still references is never reused; the code reintroduced it by recycling `Node` objects. The fix is to stop reusing node identity (allocate a 16–24 byte node per push and pool only the buffers), or to version the head, or to use a lock or a proven library queue. And I would ask why a hand-written lock-free structure exists here at all.

### Mechanism from first principles

The code, reduced:

```java
final class BufferPool {
    static final class Node { final ByteBuffer buf; Node next; Node(ByteBuffer b) { buf = b; } }
    private final AtomicReference<Node> head = new AtomicReference<>();

    Node acquire() {
        for (;;) {
            Node h = head.get();
            if (h == null) return null;
            Node n = h.next;                    // (1) read successor
            if (head.compareAndSet(h, n))       // (2) succeeds if head == h by identity
                return h;
        }
    }

    void release(Node node) {                   // the SAME Node object returns to the stack
        for (;;) {
            Node h = head.get();
            node.next = h;
            if (head.compareAndSet(h, node)) return;
        }
    }
}
```

The correctness argument for a Treiber stack is: "if head is still `h`, nothing changed, so `h.next` is still the right successor." That inference holds only if a given node can be at the head at most once in the lifetime of any thread that observes it. Recycling breaks that.

```
Stack: head -> A -> B -> C

T1: acquire()   h = A, n = A.next = B          <- preempted between (1) and (2)
T2: acquire()   CAS(A -> B) ok, owns A          head -> B -> C
T2: acquire()   CAS(B -> C) ok, owns B          head -> C
T2: release(A)  A.next = C, CAS(C -> A) ok      head -> A -> C      (T2 still owns B)
T1: resumes     CAS(head, A, B): head == A, so it SUCCEEDS
                                                head -> B -> C      (B is in use by T2)
T3: acquire()   gets B                          T2 and T3 now write into the same buffer
```

A second variant loses nodes instead of duplicating them: if, while T1 sleeps, others pop A, push X, push A, the stack is `A -> X -> B -> C`; T1's compare-and-set installs B and X is unreachable forever. The pool slowly shrinks.

**Why it is rare.** T1 must be paused between two adjacent instructions for long enough that other threads complete at least two pops and one push of the same node. The window is a few nanoseconds wide; it is hit only when the operating system deschedules T1 exactly there (timer interrupt, more runnable threads than cores, a page fault). With 64 threads doing millions of operations per second, a one-in-10^11 event occurs every few hours. A unit test with four threads on an idle machine runs perhaps 10^7 operations with almost no preemption, so it will pass indefinitely.

**Why a garbage collector normally prevents it.** In C the hazard is that A is freed and the allocator returns the same address for a new node. In Java, as long as T1 holds a reference to A, the collector cannot reclaim A and no new object can have A's identity. If every push allocates a fresh node, "head is A again" can only mean "A was never popped". Reusing node objects by hand is manual memory management, and it brings the manual-memory bug with it.

### Diagnosis

1. **Read the code for the pattern**: a compare-and-set whose new value was computed from a field of the expected object (`h.next`), combined with objects that can leave and re-enter the structure. That is sufficient for a finding; no reproduction is needed to act.
2. **Add ownership checks in production** to turn silent corruption into a precise signal. A per-buffer `AtomicBoolean inUse` (or an owner thread id), set on acquire with `compareAndSet(false, true)` and cleared on release; a failed set is logged with both stack traces. This costs one uncontended atomic per operation and gives the exact moment of double hand-out.
3. **Account for nodes**: export `capacity`, `acquired − released`, and a periodic stack walk count. `walked + outstanding != capacity` proves loss or duplication.
4. **Reproduce with a stress harness**, not a unit test (follow-up 3). With jcstress the forbidden outcome typically appears within seconds.
5. **Rule out look-alikes**: a caller that releases the same buffer twice, or uses a buffer after releasing it, produces the same symptom. The ownership flag distinguishes them: double release fails the clear, ABA fails the set.

What the evidence looks like when the hypothesis is right: the double hand-out log shows two *acquire* stacks for one buffer with no release between them, and the node count drifts.

### Fix

**Immediate mitigation:** put a lock around the two operations. It is three lines, obviously correct, and removes the corruption today.

```java
private final ReentrantLock lock = new ReentrantLock();
private final ArrayDeque<ByteBuffer> free = new ArrayDeque<>();

ByteBuffer acquire() { lock.lock(); try { return free.pollFirst(); } finally { lock.unlock(); } }
void release(ByteBuffer b) { lock.lock(); try { free.addFirst(b); } finally { lock.unlock(); } }
```

**Durable fix A — keep lock-freedom, stop recycling nodes.** Pool the 64 KB buffers, not the 16–24 byte nodes. An immutable node allocated per push cannot be ABA'd.

```java
final class BufferPool {
    private record Node(ByteBuffer buf, Node next) {}
    private final AtomicReference<Node> head = new AtomicReference<>();

    ByteBuffer acquire() {
        for (;;) {
            Node h = head.get();
            if (h == null) return null;
            if (head.compareAndSet(h, h.next())) return h.buf();
        }
    }

    void release(ByteBuffer buf) {
        for (;;) {
            Node h = head.get();
            if (head.compareAndSet(h, new Node(buf, h))) return;
        }
    }
}
```

**Durable fix B — zero allocation, versioned head.** If allocation on this path is truly unacceptable, address buffers by index and pack a version counter with the head index into one `long`. Every successful operation increments the version, so a head that "came back" does not compare equal.

```java
final class IndexedBufferPool {
    private static final int NIL = -1;
    private final ByteBuffer[] buffers;
    private final AtomicIntegerArray next;   // next.get(i) = index below slot i
    private final AtomicLong head;           // high 32 bits: version; low 32 bits: top index

    IndexedBufferPool(int count, int size) {
        buffers = new ByteBuffer[count];
        next = new AtomicIntegerArray(count);
        for (int i = 0; i < count; i++) {
            buffers[i] = ByteBuffer.allocateDirect(size);
            next.set(i, i - 1);              // slot 0 points at NIL
        }
        head = new AtomicLong(pack(0, count - 1));
    }

    private static long pack(int version, int index) { return ((long) version << 32) | (index & 0xFFFFFFFFL); }
    private static int index(long h)   { return (int) h; }
    private static int version(long h) { return (int) (h >>> 32); }

    /** Returns a slot index, or -1 if the pool is empty. */
    int acquire() {
        for (;;) {
            long h = head.get();
            int top = index(h);
            if (top == NIL) return NIL;
            int below = next.get(top);       // may be stale; the versioned CAS then fails
            if (head.compareAndSet(h, pack(version(h) + 1, below))) return top;
        }
    }

    void release(int slot) {
        for (;;) {
            long h = head.get();
            next.set(slot, index(h));        // slot is exclusively ours until the CAS succeeds
            if (head.compareAndSet(h, pack(version(h) + 1, slot))) return;
        }
    }

    ByteBuffer buffer(int slot) { return buffers[slot]; }
}
```

**Durable fix C — do not own this code.** `ArrayBlockingQueue`, `ConcurrentLinkedDeque`, a JCTools multi-producer multi-consumer array queue, or simply the pooled allocator of the networking library already in the service.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Lock + `ArrayDeque` | Trivially correct, bounded, easy to instrument | Serialises callers; a preempted holder stalls everyone | Default until a profile shows the lock is hot |
| Fresh node per push | Lock-free and ABA-free with five lines of change | One small allocation per release; nodes that sit long are promoted and die in old generation | Lock is measurably contended and allocation is tolerable |
| Versioned head (index + stamp) | Lock-free, no allocation | More code to get wrong; 32-bit version can theoretically wrap; callers handle indices | Allocation-free requirement that is real and measured |
| `AtomicStampedReference` | Textbook ABA fix | Allocates an internal pair on every successful update, so it does not avoid allocation; still recycles nodes with a mutable `next` | Rarely; it is the worst of both here |
| Thread-local caches in front of a shared pool | Removes most shared operations entirely | Memory stranded per thread; poor fit with virtual threads (J03) | Very high acquire/release rates on platform threads |
| Library queue | Tested by others, documented semantics | A dependency; FIFO instead of LIFO loses some cache warmth | Almost always |

### How the fix itself can fail

- **The fresh-node version is edited back.** Someone "optimises" by caching nodes again. Guardrail: a comment stating the invariant ("nodes are never reused; that is what makes the CAS sound") and the jcstress test in CI.
- **Version wrap in fix B.** ABA needs exactly a multiple of 2^32 successful operations while one thread is paused between read and compare-and-set. At 10 million operations per second that is a 7-minute pause landing on an exact count; acceptable, but state it. Use a 48-bit version if the index space allows.
- **Double release.** None of the stacks defend against a caller releasing the same buffer twice; that creates a cycle or a duplicate. Guardrail: the per-buffer `inUse` flag, kept permanently.
- **Lock convoy.** With the lock fix, a holder descheduled inside the critical section blocks all 64 threads for a scheduling quantum. Guardrail: keep the critical section to the deque operation only; measure lock wait with Java Flight Recorder (JFR) `jdk.JavaMonitorEnter` or `jdk.ThreadPark` events.
- **Pool exhaustion semantics.** Lock-free `acquire` returns null when empty; callers that spin on null create a livelock-shaped CPU burn. Decide explicitly: fail, allocate a temporary buffer, or block with a deadline.

### Follow-ups

**1.** ABA needs an identity to be reused while some thread still holds the old meaning of it. A garbage collector forbids that: an object referenced from a thread's stack is live, so no later allocation can be confused with it, and its fields are not recycled. Idiomatic Java lock-free code allocates a new node per insertion and so gets ABA-safety for free. The pool recycled `Node` objects to avoid allocation — effectively a hand-written free list — and the same object re-entered the structure with a different `next`. Identity was reused, the collector's guarantee was bypassed, and the classic manual-memory bug came back. The same hazard exists whenever the compared value is an index, a counter that can return to a prior value, or a pooled object.

**2.** *No recycling of nodes:* smallest change, removes the root cause, costs one short-lived allocation per push (a bump of the thread-local allocation pointer, a few nanoseconds). *`AtomicStampedReference`:* pairs the reference with an integer stamp and compares both; it works, but the JDK implementation allocates a new internal pair object on each successful update, so it reintroduces the allocation the recycling was meant to avoid, and adds an indirection on every read. In Java it has no advantage over fresh nodes for this use. A packed `AtomicLong` (fix B) is the allocation-free form of the same idea. *A lock:* correct by inspection, bounded cost, supports blocking with a timeout when the pool is empty, and is what I would ship first. My ranking: lock now; fresh nodes if a profile demands lock-freedom; versioned index only with evidence.

**3.** Unit tests do not find it; they do not control interleavings. Tools that do: **jcstress** (the OpenJDK concurrency stress harness) runs small actor methods against shared state millions of times with varied scheduling and compiler modes and classifies outcomes; **Lincheck** (JetBrains) explores interleavings by model checking and checks linearizability against a sequential specification, and prints the failing schedule. A jcstress test that states the invariant "every buffer is in exactly one place":

```java
@JCStressTest
@Outcome(id = "true",  expect = Expect.ACCEPTABLE, desc = "each node held once or in the stack")
@Outcome(id = "false", expect = Expect.FORBIDDEN,  desc = "node duplicated or lost (ABA)")
@State
public class PoolAbaTest {
    final BufferPool pool = BufferPool.withBuffers(3);
    BufferPool.Node x, a, b;

    @Actor public void popper()  { x = pool.acquire(); }
    @Actor public void churner() { a = pool.acquire(); b = pool.acquire(); if (a != null) { pool.release(a); a = null; } }

    @Arbiter public void check(Z_Result r) {
        Set<BufferPool.Node> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        boolean unique = true;
        for (BufferPool.Node n : new BufferPool.Node[] { x, b }) if (n != null) unique &= seen.add(n);
        for (BufferPool.Node n; (n = pool.acquire()) != null; ) unique &= seen.add(n);
        r.r1 = unique && seen.size() == 3;
    }
}
```

Run it on a machine with more actors than cores as well, since preemption is what opens the window. Keep the production ownership flag too: stress tests show the bug exists, the flag shows it in the field.

**4.** Uncontended, all variants cost tens of nanoseconds. Under 64-thread contention the picture changes. Every Treiber stack, however it handles ABA, funnels all threads through one cache line (the head): each successful compare-and-set invalidates everyone else's copy, most attempts fail and retry, and throughput flattens or falls as threads are added (the mechanism in J23). Fresh nodes add an allocation per push; that is cheap, but nodes that stay in the pool across a young collection get promoted and add old-generation garbage. The stamped reference adds an allocation and a pointer chase. A lock under heavy contention parks and unparks threads (microseconds each) and suffers when a holder is descheduled, but with a critical section of about 20 ns it is competitive up to moderate contention. If the pool head is truly the bottleneck, the answer is not a cleverer compare-and-set but less sharing: per-thread or per-core caches, or striped sub-pools.

**5.** Not without numbers. I would ask for the profile showing that a lock around a deque is the bottleneck, the allocation budget that forbids one small node, and the test plan. Custom lock-free code is expensive to review (few people can), does not fail in tests, and fails in production as data corruption rather than as an exception. My rule for a platform: use `java.util.concurrent` or a maintained library first; a hand-written lock-free structure needs a measured need, a written invariant, a jcstress or Lincheck suite in CI, and a named owner. Here the buffers are 64 KB; the node is 24 bytes. The optimisation that caused the bug was saving 0.04% of the memory being pooled.

### What a weak answer misses

- The exact interleaving, and that the failure is a wrong `next`, not a wrong head.
- That `AtomicStampedReference` allocates per update, so it defeats the reason nodes were recycled.
- That GC is what normally makes Java lock-free code ABA-safe, and that object pooling opts out of that protection.
- That the head of any Treiber stack is a single contended cache line, so "lock-free" is not "scalable".
- A way to detect it in production (ownership flag, node accounting) rather than only in tests.

Related: J23 (cache-line contention on a compare-and-set), J24 (false sharing), J25 (memory model and safe publication), J28 (single-writer designs avoid the problem), J03 (thread-local caches and virtual threads).

---

## J23 — Metrics counters that throttle a 64-core machine

### The 60-second answer

"Lock-free" describes progress guarantees, not scalability. An `AtomicLong` is one 8-byte word in one cache line, and a core can only write a line it owns exclusively. When 64 cores increment the same counter, the line is passed from core to core for every single increment, each hand-off costing tens to a hundred-plus nanoseconds of stalled pipeline, and the increments are effectively executed one at a time by the whole machine. Six shared counters per request make every request queue for those lines six times. By Amdahl's law, scaling to 18 of 64 cores means only about 4% of each request is serialised — which is exactly what a handful of contended cache-line transfers looks like. The fix is to stop sharing the write: `LongAdder` stripes the count over per-thread-hashed, padded cells so writers almost never touch the same line, and pays for it with a slower, non-atomic `sum()`. I would also check the six counters are not adjacent in memory, and confirm the result with hardware counters rather than with the throughput graph alone.

### Mechanism from first principles

**Cache-line ownership.** Each core has private L1/L2 caches. The coherence protocol (MESI: Modified, Exclusive, Shared, Invalid) allows many cores to hold a line in Shared state for reading, but a write requires the line in Modified/Exclusive state in exactly one core. To write, a core sends a request-for-ownership; every other copy is invalidated; the line's contents travel to the writer.

```
Core 0                     Core 1                     Core 2
lock xadd [ctr]            lock xadd [ctr]            lock xadd [ctr]
  line: M                    line: I  -> RFO            line: I  (waiting)
  line: I  <- invalidate     line: M  (increments)
                             line: I  <- invalidate     line: M  (increments)
  RFO again ...
```

On x86, HotSpot compiles `AtomicLong.incrementAndGet` to a single `lock xadd` instruction; it does not fail and retry, but it cannot execute until the core owns the line. On AArch64 without the LSE atomic instructions, and for any compare-and-set loop (`updateAndGet`, `compareAndSet` retry loops), there is a second cost: the attempt can fail because another core won the line in between, and the loop retries — work done and thrown away, which gets worse as contenders are added.

**Why CPU is "busy".** A core waiting for a cache line is not idle to the operating system. It is executing an instruction that takes 100 ns instead of 1 ns. The profiler therefore attributes 30% of CPU to `incrementAndGet`, and the hardware reports a high cache-miss count for a method that touches 8 bytes.

**The arithmetic.** With a serial fraction `s`, speed-up on `N` cores is `1 / (s + (1 − s)/N)`. The service gets 18x on 64 cores:

```
1/18 = s + (1 − s)/64
0.0556 = s + 0.0156 − 0.0156 s
s ≈ 0.0406          -> about 4% of each request is effectively single-file
```

If a request costs 10 µs of CPU and performs six increments on contended lines at about 70 ns per hand-off, that is 6 x 70 ns = 420 ns, or 4.2% of the request. The numbers fit: six increments are enough to cap a 64-core machine at 18. Uncontended, the same six increments would cost about 30 ns in total.

**Why it appeared on the 64-core hosts.** On 8 or 16 cores the same 4% serial fraction gives 6.2x and 10x — close enough to linear that nobody looked. Contended hand-offs also get more expensive with more cores and more sockets (a cross-socket transfer costs more than one within a shared L3). The bug was always there; the hardware made it visible.

**Adjacent counters.** The six counters are fields of one metrics object. If they are `AtomicLong` objects allocated one after another, each is 24 bytes and six of them occupy 144 contiguous bytes: two to three 64-byte lines. If they are `volatile long` fields updated through field updaters or `VarHandle`s, all 48 bytes sit in one line. Either way, a thread incrementing counter 1 invalidates the line holding counters 2 and 3 for every other core. That is false sharing layered on top of true sharing.

### Diagnosis

1. **CPU profile** with an unbiased sampler (async-profiler, or JFR execution samples; see J39 on safepoint bias):

```bash
asprof -d 30 -e cpu -f /tmp/cpu.html <pid>
```

Expect a wide frame for `AtomicLong.incrementAndGet` / `Unsafe.getAndAddLong` under the metrics call, with almost no children. A hot leaf that does nothing computational is the signature of memory stalls.

2. **Scaling curve.** Run the load test at 8, 16, 32 and 64 cores (`taskset -c 0-15 java ...`). Flat or declining throughput per core, with CPU at 100%, indicates contention on shared memory rather than a lock (a lock would show blocked threads and idle CPU).

3. **Hardware counters** (bare metal or an instance type that exposes the performance monitoring unit; many virtualised hosts do not):

```bash
perf stat -e cycles,instructions,cache-references,cache-misses -p <pid> -- sleep 20
```

Instructions per cycle well below 1 for code that should run at 2–3 confirms the cores are stalled, not computing.

4. **Which line.** `perf c2c` (cache-to-cache) finds lines that are written by one core and loaded by another:

```bash
perf c2c record -g -p <pid> -- sleep 10
perf c2c report --stdio
```

In the "Shared Data Cache Line Table", the offending line is at the top with a large share of HITM events (a load that hit a line Modified in another core's cache), and the per-offset breakdown shows several distinct offsets within one 64-byte line being written by many CPUs. Several offsets means false sharing between the counters; one offset means pure true sharing. To map addresses to Java code, start the JVM with `-XX:+PreserveFramePointer` and produce a symbol map with `jcmd <pid> Compiler.perfmap`.

5. **Rule out** real lock contention (`jcmd <pid> Thread.print` shows no `BLOCKED` threads; JFR has no long `jdk.JavaMonitorEnter` events) and GC (GC CPU share is flat).

### Fix

**Immediate mitigation:** replace the six `AtomicLong`s with `LongAdder`. The change is mechanical and safe for counters that are written often and read occasionally.

```java
final class RequestMetrics {
    private final LongAdder requests = new LongAdder();
    private final LongAdder errors   = new LongAdder();
    private final LongAdder bytesIn  = new LongAdder();
    // ...

    void onRequest(int bytes, boolean failed) {
        requests.increment();
        bytesIn.add(bytes);
        if (failed) errors.increment();
    }

    long requestCount() { return requests.sum(); }   // not an atomic snapshot
}
```

Check first whether the metrics library can simply be upgraded or reconfigured: the mainstream ones (Micrometer, Dropwizard Metrics, the Prometheus Java client) already use adders for counters — verify for the version in use. A custom or very old registry is the usual culprit.

What changes in memory:

```
AtomicLong:   [ value ]                                  <- all 64 cores write this one line

LongAdder:    [ base ]   cells -> [ pad | cell 0 | pad ] <- threads whose probe hashes to 0
                                  [ pad | cell 1 | pad ] <- threads whose probe hashes to 1
                                  ...
                                  [ pad | cell 63| pad ]
              sum() = base + cell 0 + ... + cell 63      (read without stopping writers)
```

**Durable fix: write less shared state per request.**

```java
final class RequestStats {                 // one per request, confined to the request's thread
    int cacheHits, cacheMisses, dbCalls;   // plain fields: no atomics, no sharing
    long bytesOut;
}

void flush(RequestStats s) {               // called once, when the request completes
    cacheHits.add(s.cacheHits);
    cacheMisses.add(s.cacheMisses);
    dbCalls.add(s.dbCalls);
    bytesOut.add(s.bytesOut);
}
```

- Aggregate inside the request and publish once. A request-scoped plain object collects its own counts with no atomics; at the end, one `add` per counter. This halves or better the number of shared writes when counters are touched several times per request.
- For histograms and timers, use a striped or per-thread recorder that the scraper swaps and merges (the HdrHistogram `Recorder` pattern), not a shared array of atomics.
- Remove counters nobody reads. Six shared writes per request for dashboards no one opens is pure cost.
- If per-core cost matters at the extreme, shard the whole metrics object per worker thread and sum at scrape time. This does not transfer to virtual threads, which are too numerous to own a slab each (J03).

**What I would not do:** add manual padding around `AtomicLong`s. It fixes the false-sharing part only; the true sharing of each counter remains and so does most of the ceiling.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `AtomicLong` | Exact value, atomic read-modify-write, 24 bytes | One line shared by all writers; ceiling on scaling | Low write rate, or the value drives decisions |
| `LongAdder` | Near-linear write scaling | `sum()` walks all cells and is not a snapshot; up to one padded cell per core of memory | Statistics: many writers, rare readers |
| Padded `AtomicLong` (`@Contended` or manual) | Removes false sharing between neighbours | True sharing remains; 128+ bytes each | Fields written by different single threads (J24) |
| Per-request aggregation then one add | Fewer shared writes without new types | Counts appear at request end, not during | Always worth doing alongside |
| Per-thread slabs summed on scrape | No shared writes at all | Memory per thread, lifecycle handling, unsuitable for virtual threads | Fixed platform-thread pools at very high rates |
| Sampling (record 1 in N) | Cuts cost by N | Statistical error; unusable for billing or limits | Very hot paths with approximate needs |

### How the fix itself can fail

- **Someone reads the adder as if it were exact.** `sum()` taken during updates can miss or include in-flight increments, and two reads are not ordered snapshots. A rate limiter or quota check built on it will over-admit. Guardrail: name and document these as statistics; keep decision-driving counts on `AtomicLong` or a proper limiter.
- **`sumThenReset()` on a live counter.** Increments that land between the per-cell read and reset can be attributed to either interval, and concurrent resets from two scrapers double-subtract. Guardrail: prefer monotonically increasing counters and compute rates in the monitoring system.
- **Memory growth with high-cardinality metrics.** A contended `LongAdder` grows to a power-of-two number of cells up to the core count, each cell padded. On 64 cores that can approach 10 KB per hot counter; a million per-customer counters would be a problem. Cells are created only under contention, so most stay small. Guardrail: bound tag cardinality.
- **Read cost moves to the scraper.** Summing thousands of adders walks many cache lines; a scrape every second on a large registry becomes visible. Guardrail: scrape intervals of 10–15 s and a scrape-duration metric.
- **The ceiling moves, it does not vanish.** After this fix the next shared line appears: a shared `Random`, a logger's sequence, an allocator lock, a connection-pool counter. Guardrail: re-run the scaling test and `perf c2c` after the change.

### Follow-ups

**1.** To write, the core must hold the line in Modified or Exclusive state. If it does not, it broadcasts a request-for-ownership; the current owner (or sharers) invalidate their copies and the data is forwarded, either directly from the other core's cache or through the shared L3. During a locked instruction the core holds the line until the read-modify-write completes, so other requesters queue. Each transfer costs on the order of tens of nanoseconds within a socket and can exceed 100 ns across sockets (order-of-magnitude figures; they vary by CPU). With `N` cores contending, the line makes `N` trips for `N` increments, and each core spends most of the operation waiting. With a compare-and-set loop there is an extra failure mode: a core reads the value, loses the line, then finds the value changed and retries, so the number of attempts per successful update grows with contention.

**2.** `LongAdder` (built on `Striped64`) keeps a `base` field and, once contention is detected, a lazily created array of `Cell`s. A thread first tries a compare-and-set on `base`; if that fails, it hashes a per-thread probe value into the cell array and compare-and-sets its cell. If that also collides, the probe is rehashed and the array may double, up to the smallest power of two at or above the CPU count. Each `Cell` is annotated `@Contended` inside the JDK, so two cells never share a line. Writers therefore converge on "one cell per active core", and each cell's line stays in one core's cache. What it gives up: there is no single value. `sum()` adds `base` and every cell without locking, so it is linear in the number of cells, touches many lines, and returns a value that may never have been the true count at any instant. There is no `compareAndSet`, no `getAndIncrement` with a meaningful return, and more memory per counter.

**3.** When the value is used to decide something or must be exact at a point in time: sequence or ID generation, a limiter that must not exceed N, optimistic version numbers, reference counts, anything using `compareAndSet`. When reads are as frequent as writes, because `sum()` costs more than a volatile read. When there are huge numbers of counters and memory matters. When contention is low — a counter touched by one or two threads gains nothing; `LongAdder` then behaves like an `AtomicLong` with an extra branch. And when a consistent snapshot across several counters is required (for example `successes + failures == total`): neither type gives that, and the answer is a lock, a single packed word, or per-thread records merged at read time.

**4.** False sharing. The six values are logically independent, but they sit within the same one to three cache lines, so a write to any one invalidates the line for threads working on the others. Worse, it multiplies the traffic: instead of six independent queues there is effectively one or two lines carrying six times the write rate. Padding each counter to its own line (so that neighbours are at least 64, better 128, bytes apart) removes this component, but each counter is still truly shared by 64 writers. `LongAdder` fixes both at once, because the hot words become per-core cells that are already padded. If I kept `AtomicLong` for an exact counter, I would isolate it from other hot fields.

**5.** Before and after, on the same hardware and load, pinned to the same cores. `perf stat`: instructions per cycle should rise and cache misses per request should fall sharply. `perf c2c report`: the line that topped the HITM table should be gone, and no new line should have taken its place at a similar level. The CPU profile should show the counter methods at well under 1%. Then the scaling curve: throughput at 16, 32, 48 and 64 cores should be close to proportional, and I would recompute the serial fraction from the 64-core speed-up to see what ceiling remains. For a microbenchmark, JMH with `-prof perfnorm` reports cache misses and cycles per operation at 1, 8 and 64 threads. Caveat: hardware events need bare metal or instances that expose them; otherwise I rely on the scaling curve and profile.

### What a weak answer misses

- Why an operation with no lock and no retries still serialises: exclusive ownership of the cache line.
- The Amdahl arithmetic showing that 4% serial work caps 64 cores at 18.
- That on x86 `incrementAndGet` is a single `lock xadd`, so "CAS retries" is not the explanation there; line transfer is.
- That `LongAdder.sum()` is neither cheap nor a snapshot, and where that makes it the wrong tool.
- That padding fixes false sharing but leaves the true sharing in place.

Related: J24 (false sharing and layout control), J22 (the contended head of a lock-free stack), J27 (read locks writing shared state), J28 (single-writer designs), J39 (profiling without safepoint bias).

---

## J24 — False sharing in a ring buffer

### The 60-second answer

`tail` is written only by the producer and `head` only by the consumer, so logically the two threads never contend. Physically, two adjacent `long` fields share one 64-byte cache line, and a core must own the whole line to write any byte of it. Every `tail` update takes the line away from the consumer's core and every `head` update takes it back, so each message costs at least two cross-core line transfers. On the old machine the two threads happened to run on cores close enough (or on hyper-thread siblings of one core) that this was cheap; on the newer machine with more cores and probably more than one socket, each transfer costs on the order of 100 ns, and 50 ns per message becomes 167 ns. The `perf c2c` HITM report on a single line is the proof. The fix has three parts: put the producer's and consumer's fields on separate lines with padding the JVM cannot reorder, have each side cache the other side's index so it reads the foreign line only when the queue looks full or empty, and replace full `volatile` writes with ordered (release) writes. Then benchmark with the threads pinned, on the hardware that will run it.

### Mechanism from first principles

```
Object layout before (one 64-byte line)
+--------+---------+---------+------------------------------+
| header | tail(8) | head(8) | buffer ref, mask, ...        |
+--------+---------+---------+------------------------------+
   producer writes ^         ^ consumer writes

Per message:
 producer core: owns line (M) -> writes tail
 consumer core: reads tail    -> line Shared in both      (HITM: load hits a line Modified elsewhere)
 consumer core: writes head   -> request-for-ownership, producer's copy Invalid
 producer core: reads head    -> line Shared again        (HITM)
 producer core: writes tail   -> request-for-ownership, consumer's copy Invalid
```

Four line movements per message, at least two of them ownership transfers. This is "false" sharing because no datum is shared for writing; the sharing is an artefact of layout.

**The numbers.** 20 million messages per second is 50 ns per message; 6 million is 167 ns. The difference, 117 ns per message, is the price of one to two cross-core transfers on the new machine. An uncontended enqueue plus dequeue is around 10–20 ns of real work, so even the old machine was spending most of its 50 ns on the cache line; it just had cheaper transfers.

**Why a `volatile` write is expensive even without sharing.** On x86 a volatile store is followed by a full StoreLoad barrier (HotSpot emits a locked instruction), which drains the store buffer and costs roughly 5–10 ns. A single-producer queue does not need that: the producer only needs its writes to become visible in order. `VarHandle.setRelease` (the older `lazySet`) gives ordered publication without the barrier.

**True sharing that remains.** The producer must learn `head` to know whether there is space; the consumer must learn `tail` to know whether there is data. If each side reads the other's field on every operation, the other side's line still moves on every message, padded or not. Each side should keep a private, possibly stale copy of the opposite index and refresh it only when the stale value says "full" or "empty".

### Diagnosis

1. **Confirm the layout** with JOL on the JDK that runs in production:

```bash
java -cp jol-cli.jar:app.jar org.openjdk.jol.Main internals com.example.SpscQueue
```

`tail` and `head` at offsets 16 and 24 (or 12 and 20) are in the same line.

2. **Confirm the traffic** (already done in the scenario):

```bash
perf c2c record -g -p <pid> -- sleep 10
perf c2c report --stdio
```

One line dominates the HITM column; the per-offset table shows two offsets 8 bytes apart, each written by one CPU and loaded by the other. Two writers on two different offsets of one line is the textbook picture.

3. **Find out where the threads run.** `ps -L -o tid,psr,comm -p <pid>` shows the processor of each thread; `lscpu -e` maps processors to cores, sockets and NUMA (non-uniform memory access) nodes. If producer and consumer sit on different sockets, the transfer cost is at its worst.

4. **Prove sensitivity to placement**, which separates this from a slower-clock or memory-speed explanation:

```bash
taskset -c 2,3   java -jar bench.jar     # two cores, same socket
taskset -c 2,34  java -jar bench.jar     # hyper-thread siblings (check lscpu for the pair)
numactl --physcpubind=2,40 java -jar bench.jar   # different sockets
```

Throughput that changes two- to five-fold with placement, on identical code, is cache-line traffic.

5. **Hardware counters per operation**: JMH with `-prof perfnorm` reports L1 data-cache load misses per operation. More than one miss per message for a queue whose data fits in L1 confirms it.

### Fix

**Immediate mitigation:** pin the two threads to two cores of the same socket (or the same physical core's two hardware threads if throughput matters more than latency isolation). This is configuration only and recovers a large part of the loss while the code change is made.

**Durable fix: layout, cached indices, ordered writes.**

```java
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

abstract class Pad0                             { long p01, p02, p03, p04, p05, p06, p07; }
abstract class ProducerFields extends Pad0      { volatile long tail; long cachedHead; }   // written by producer only
abstract class Pad1 extends ProducerFields      { long p11, p12, p13, p14, p15, p16, p17; }
abstract class ConsumerFields extends Pad1      { volatile long head; long cachedTail; }   // written by consumer only
abstract class Pad2 extends ConsumerFields      { long p21, p22, p23, p24, p25, p26, p27; }

public final class SpscQueue<E> extends Pad2 {
    private static final VarHandle TAIL, HEAD;
    static {
        try {
            MethodHandles.Lookup l = MethodHandles.lookup();
            TAIL = l.findVarHandle(ProducerFields.class, "tail", long.class);
            HEAD = l.findVarHandle(ConsumerFields.class, "head", long.class);
        } catch (ReflectiveOperationException e) { throw new ExceptionInInitializerError(e); }
    }

    private final E[] buffer;      // read-only after construction: stays Shared, never bounces
    private final int mask;
    private final int capacity;

    @SuppressWarnings("unchecked")
    public SpscQueue(int capacityPowerOfTwo) {
        if (Integer.bitCount(capacityPowerOfTwo) != 1) throw new IllegalArgumentException("power of two required");
        capacity = capacityPowerOfTwo;
        mask = capacity - 1;
        buffer = (E[]) new Object[capacity];
    }

    /** Producer thread only. */
    public boolean offer(E e) {
        long t = tail;
        if (t - cachedHead >= capacity) {        // looks full: refresh the stale copy
            cachedHead = head;                   // the only read of the consumer's line
            if (t - cachedHead >= capacity) return false;
        }
        buffer[(int) t & mask] = e;
        TAIL.setRelease(this, t + 1);            // ordered store, no StoreLoad barrier
        return true;
    }

    /** Consumer thread only. */
    public E poll() {
        long h = head;
        if (h >= cachedTail) {                   // looks empty: refresh
            cachedTail = tail;                   // the only read of the producer's line
            if (h >= cachedTail) return null;
        }
        int i = (int) h & mask;
        E e = buffer[i];
        buffer[i] = null;
        HEAD.setRelease(this, h + 1);
        return e;
    }
}
```

Correctness of the publication: the element is stored before the release-store of `tail`, and the consumer reads `tail` with volatile semantics before reading the slot, so the slot write is visible to it. The same holds in reverse for the nulling and `head`.

**In practice** I would use the JCTools SPSC array queue or the LMAX Disruptor, which implement exactly this and are tested on many CPUs, and keep the hand-written version for understanding.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Class-hierarchy padding | Works on every JDK without flags | Verbose; relies on superclass fields being laid out before subclass fields (true in HotSpot, not specified) | Libraries and application code today |
| `@Contended` | Declarative, groups fields, padding width tunable | Internal annotation; ignored for application classes unless `-XX:-RestrictContended`; needs `--add-exports` to compile | JDK internals; applications that control their JVM flags |
| Padding fields in the same class | Looks simple | The JVM orders fields by size and type, so the pads need not surround the hot field | Never rely on it |
| Arrays with spaced slots (`long[]`, use index 8, 16, ...) | Layout is under your control, no annotations | Bounds checks and indirection; array header may share a line with slot 0 | Per-thread counters and striped state |
| Thread pinning only | No code change | Fragile operations; does not remove the transfers, only cheapens them | Immediate mitigation |
| Library queue | Proven layout and memory-ordering | Dependency; less control | Default |

### How the fix itself can fail

- **Layout changes under you.** Field layout is an implementation detail; the JDK 15 layout rework changed how gaps are filled. Guardrail: a test that uses JOL to assert `head` and `tail` are at least 64 bytes apart (128 if you care about adjacent-line prefetching), run on every JDK and with compact headers on and off.
- **`@Contended` silently off.** Without `-XX:-RestrictContended` the annotation does nothing and there is no warning. Guardrail: the same layout assertion, executed at startup in production mode.
- **64 bytes is not always the line.** Intel's adjacent-line prefetcher makes neighbours within 128 bytes interact, and some ARM designs (Apple's) use 128-byte lines; this is why the JDK's own contended padding defaults to 128 bytes. Guardrail: pad to 128 where memory allows.
- **Stale cached index bugs.** Using `cachedHead` for anything other than the "is there space" fast path (for example reporting size) gives wrong answers. Guardrail: `size()` reads both real indices and is documented as approximate.
- **Single-producer contract violated.** With release-stores and no compare-and-set, a second producer thread silently overwrites slots. Guardrail: assert the calling thread in debug builds; give the type a name that says SPSC.
- **Empty-queue sharing in the data array.** When the consumer keeps up, producer and consumer work on adjacent slots of `buffer`, which share a line. This is true sharing of data in flight and cannot be padded away cheaply; batching (drain many per wake-up) reduces it.

### Follow-ups

**1.** Because the cost is the cost of moving a cache line between the two cores, and that depends on topology. Two hardware threads of one physical core share L1 and L2: no transfer at all, though they compete for execution resources. Two cores on one socket exchange the line through or alongside the shared L3: tens of nanoseconds. Two cores on different sockets exchange it over the inter-socket link: often above 100 ns. The newer machine has more cores, probably two sockets or a larger mesh, and the scheduler is free to place the threads far apart and to migrate them. More cores also means the scheduler is less likely to co-locate them by accident. Same code, same line traffic, higher price per transfer.

**2.** (a) Padding fields declared in the same class: unreliable, because HotSpot sorts fields by size and kind and may place the pads together elsewhere. HotSpot does not remove unused fields, so the padding is not optimised away, but its position is not guaranteed. (b) Class-hierarchy padding: superclass fields are laid out before subclass fields, so pads in a parent and a child bracket the hot field in between. This survives reordering within each class and is what JCTools and the Disruptor use. (c) `@Contended`: the JVM itself inserts padding and can group fields. (d) Array-based spacing: put hot values in an array at indices a line apart; arrays are never reordered. (e) Separate objects per role: weak, because the allocator places consecutive allocations next to each other and the collector may move them together later. I would use (b) for portable code, (c) where I own the JVM flags, and verify either with JOL.

**3.** The annotation is `jdk.internal.vm.annotation.Contended` in `java.base`. For classes outside the JDK it is ignored unless the JVM runs with `-XX:-RestrictContended`. The package is not exported, so compilation needs `--add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED` (or the named module). Padding width comes from `-XX:ContendedPaddingWidth` (default 128 bytes), and `-XX:-EnableContended` turns the feature off entirely. Fields can be tagged with a group name so that fields used together share a padded region. Costs: it is an internal API with no compatibility promise, every consumer of a library would need the flag, and a missing flag fails silently. That is why libraries use hierarchy padding instead.

**4.** Each side should cache the opposite index (`cachedHead` in the producer, `cachedTail` in the consumer), refreshing only on apparent full or empty, so the foreign line is read once per lap or per burst rather than once per message. Each side can also read its own index with a plain read, since only it writes that field. The `buffer` reference, `mask` and `capacity` should be `final` and located away from the hot indices so they remain in Shared state permanently. Writes of the indices should be release-stores rather than volatile stores. Beyond that, batching — the producer publishing `tail` once per batch, the consumer draining everything up to `cachedTail` before publishing `head` — divides the remaining cross-core traffic by the batch size, at the cost of slightly later visibility.

**5.** Use JMH with a `@Group` containing one producer and one consumer thread, several forks, and enough warm-up for the JIT to settle. Pin the JVM to a chosen pair of cores and repeat for the three placements (siblings, same socket, cross-socket), because the unpinned average hides a bimodal distribution. Run on the production CPU model, with the production JDK and flags. Record hardware counters per operation (`-prof perfnorm`): L1 misses, cycles, instructions. Measure three regimes separately — consumer faster (queue mostly empty), producer faster (mostly full), balanced — because the cached-index optimisation behaves differently in each. Report latency distribution as well as throughput, with a load generator that does not suffer coordinated omission. Verify the layout with JOL in the same run, and confirm with `perf c2c` that the HITM line is gone rather than inferring it from throughput.

### What a weak answer misses

- That padding alone leaves each side reading the other's index every message; cached indices are what remove the remaining traffic.
- That same-class padding fields can be reordered, and `@Contended` is ignored in application code without a flag.
- The role of thread placement, and therefore why a benchmark without pinning is not reproducible.
- That a volatile store carries a barrier a single-writer design does not need.
- A layout assertion to stop the fix regressing on the next JDK or flag change.

Related: J23 (true sharing on counters), J28 (ring buffers as the input to a single writer), J25 (what volatile and release-stores guarantee), J21 (compact headers change field offsets).

---

## J25 — Works on x86, breaks on Graviton

### The 60-second answer

Both bugs are data races, and under the Java Memory Model (JMM) a data race means a reading thread has no guarantee about which writes it sees or in what order. In the double-checked locking code, the first, unsynchronised read of `instance` is not ordered after the constructor's writes by any happens-before edge, so a reader may legally see a non-null reference to an object whose fields still hold their default values — hence `NullPointerException` on the routing rules. In the flag loop, the read of `running` is not ordered after the other thread's write, so the just-in-time (JIT) compiler may legally read the field once, before the loop, and never again. x86 did not make the code correct; its strong store ordering merely made the first bug almost impossible to observe. ARM's weak ordering removed that accident. The second bug is not an ARM bug at all — it is a compiler transformation that is legal on every platform and depends on when the loop gets compiled. Fixes: publish the singleton safely (holder class, or `volatile`, or `final` fields with proper construction) and make the flag `volatile` or use interruption. Then find the rest of the class of bug with static analysis and stress tests on ARM hardware.

### Mechanism from first principles

**The model.** The JMM defines a partial order, happens-before, created by: program order within a thread, unlocking then locking the same monitor, writing then reading the same `volatile` field, `Thread.start` and `join`, and the end of a constructor for `final` fields (a separate "freeze" rule). If a write and a read of the same non-volatile field are not ordered by happens-before, that is a data race, and the read may return the default value, an older value or the newest value. Compilers and processors are free to reorder anything that single-threaded code and happens-before cannot detect.

**Bug 1.**

```java
class RouterHolder {
    private static RoutingRules instance;            // not volatile

    static RoutingRules get() {
        if (instance == null) {                      // (R1) racy read, no lock
            synchronized (RouterHolder.class) {
                if (instance == null)
                    instance = new RoutingRules();   // (W) allocate, run constructor, publish
            }
        }
        return instance;                             // (R2) another racy read
    }
}

class RoutingRules {
    private Map<String, Route> rules;                // not final
    RoutingRules() { rules = loadRules(); }
    Route route(String k) { return rules.get(k); }   // NPE if rules is still null
}
```

`instance = new RoutingRules()` is three steps: allocate zeroed memory, run the constructor (store to `rules`), store the reference into `instance`. Inside the writing thread these are in program order. For a reader at R1 that does not take the lock there is no happens-before edge to any of them, so it may observe the third store without the second.

```
Thread A (holds lock)                         Thread B (no lock)
  mem = allocate                 rules = null
  store mem.rules = <map>        ---- still in A's store buffer / not yet visible ----
  store instance = mem           ---- visible ----
                                              R1: instance != null   -> skip the lock
                                              instance.route(k): rules == null -> NPE
  (store to rules becomes visible later)
```

Two independent things can produce that order: the JIT may inline the constructor and emit the reference store before the field store, and the processor may make the two stores visible to other cores out of order. Java guarantees the reader sees at least default values (never garbage), which is why the symptom is a clean `NullPointerException`.

**Bug 2.**

```java
private boolean running = true;                      // not volatile
void loop() { while (running) { step(); } }          // what the source says
// what the optimising compiler may produce once step() is inlined:
//   if (running) { while (true) { step(); } }
```

Within the looping thread nothing writes `running`, and there is no synchronisation action in the loop, so the compiler may treat the field as loop-invariant and hoist the read. Another thread's write is then never observed. This depends on whether and when the loop is compiled by the optimising compiler (including on-stack replacement of a running loop) and on whether the body contains a call the compiler cannot see through. That is why it is "occasional", and why it also happens on x86.

### Diagnosis

1. **Read the stack trace and the code together.** A `NullPointerException` on a field assigned unconditionally in the constructor, reached through a lazily initialised static with an unsynchronised first check, is conclusive by inspection. No reproduction is required to justify the fix.
2. **Characterise the timing.** Bug 1 clusters in the first milliseconds after startup or after the first use of the singleton, when several threads race through `get()`. Correlate exception timestamps with pod start times; a match is strong evidence.
3. **For the hung loop**, take a thread dump and a look at the heap:

```bash
jcmd <pid> Thread.print | grep -A12 'worker-loop'       # RUNNABLE, inside loop(), burning a core
jcmd <pid> GC.heap_dump /tmp/h.hprof                    # then inspect the object: running == false
```

A thread still iterating while the heap shows `running == false` proves the read was hoisted. Optionally confirm with the compiled code (`-XX:+UnlockDiagnosticVMOptions -XX:CompileCommand=print,*Worker.loop`, which requires the hsdis disassembler): the loop body contains no load of the field.

4. **Reproduce in a harness**, not in the service. A jcstress test with one actor publishing and one reading, run on an ARM host, shows the forbidden outcome ("non-null reference, null field") within minutes; on x86 it may never appear. The absence on x86 is not evidence of correctness.
5. **Rule out look-alikes**: a constructor that leaks `this` (registers a listener before finishing), or a `reload()` method that mutates the rules map in place while readers use it. Both are also unsafe publication and are fixed by the same redesign.

### Fix

**Immediate mitigation:** two one-word changes that are safe to ship today.

```java
private static volatile RoutingRules instance;
private volatile boolean running = true;
```

**Durable fix for the singleton:** remove hand-written lazy initialisation.

```java
// Initialization-on-demand holder: lazy, thread-safe, no synchronisation on the read path.
final class Router {
    private Router() {}
    private static final class Holder { static final RoutingRules INSTANCE = new RoutingRules(); }
    static RoutingRules rules() { return Holder.INSTANCE; }
}
```

Class initialisation runs under a per-class lock and establishes happens-before to every thread that later uses the class, and the JIT treats the `static final` as a constant after initialisation. Also make the object itself immutable so that it is safe however it is published:

```java
final class RoutingRules {
    private final Map<String, Route> rules;                     // final + immutable contents
    RoutingRules() { this.rules = Map.copyOf(loadRules()); }    // do not let `this` escape here
}
```

If the rules must be reloadable, publish whole immutable snapshots through one `volatile` field or an `AtomicReference` (the pattern in J27), rather than mutating shared state.

If double-checked locking must stay (an instance field, per-key laziness), write it correctly:

```java
private volatile RoutingRules instance;

RoutingRules get() {
    RoutingRules r = instance;                 // one volatile read on the fast path
    if (r == null) {
        synchronized (this) {
            r = instance;
            if (r == null) instance = r = new RoutingRules();
        }
    }
    return r;                                  // return the local, not a second read
}
```

**Durable fix for the loop:** a `volatile` flag is sufficient for visibility, but it cannot wake a thread blocked in `step()`. Prefer cooperative interruption, which does both:

```java
void loop() {
    while (!Thread.currentThread().isInterrupted()) {
        try { step(); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }   // restore and exit
    }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Eager `static final` | Simplest; safe by class initialisation | Initialised at class load even if unused; failure surfaces as `ExceptionInInitializerError` | Cheap objects, or ones always needed |
| Holder idiom | Lazy, lock-free reads, constant-folded | Static only; a failed initialisation leaves the class permanently unusable (`NoClassDefFoundError` afterwards) | Lazy static singletons |
| `volatile` double-checked locking | Lazy for instance fields; can retry after failure | A volatile read per access; easy to write wrongly | Per-instance or per-key laziness |
| `final` fields + immutable object | Safe even through a racy publication | Only covers what is reachable from final fields at the end of construction; no `this` escape allowed | Always, as defence in depth |
| `synchronized` accessor | Obviously correct | Lock on every read; contention on hot paths; pinned virtual threads on JDK 21–23 if it blocks inside | Cold paths |
| Dependency-injection container singleton | Initialised once, before threads serve traffic | Start-up ordering is the container's | Most application services |

### How the fix itself can fail

- **`volatile` on the reference, mutable object behind it.** Volatile orders the publication, not later mutations. If `reload()` clears and refills the map in place, readers still race. Guardrail: the published object is immutable; updates swap the reference.
- **Holder initialisation that can fail.** If `loadRules()` throws once (remote configuration unavailable at start), every later call fails with `NoClassDefFoundError` until restart. Guardrail: holder idiom only for initialisation that cannot fail; otherwise the volatile form with explicit retry and a readiness gate.
- **`this` escapes during construction.** Registering a listener or starting a thread in the constructor voids the `final` guarantee and can expose the object before the volatile store. Guardrail: static factory that constructs, then registers.
- **Compound actions on a volatile.** `volatile int count; count++` is still a lost-update race. Guardrail: atomics or locks for read-modify-write.
- **Interrupt swallowed.** A `catch (InterruptedException e) {}` inside `step()` clears the flag and the loop never ends (the same defect as in J34). Guardrail: lint rule against empty interrupt handlers.
- **"It passes on x86" becomes the test.** Guardrail: concurrency stress tests run on ARM runners in CI, since that is where production now is.

### Follow-ups

**1.** A thread that obtains the reference through a data race can see any subset of the constructor's writes to non-final fields, each field independently either at its default (null, 0, false) or at its written value, and can see different states on successive reads. It can also see the object's own fields initialised but objects reachable from them not yet populated (a non-null map that is still empty). It cannot see uninitialised memory; default values are guaranteed. The reason is the absence of a happens-before edge: construction and publication are ordered only for the constructing thread, and both the compiler (inlining the constructor and scheduling the reference store early) and the hardware (making stores visible out of order) may exploit that. The second racy read at `return instance` has the same problem, which is why the correct form reads into a local once.

**2.** `volatile`: a write happens-before every subsequent read of that field, and all volatile accesses form a single total order consistent with program order. Because happens-before is transitive, everything the writer did before the volatile write (the whole constructor) is visible to a reader after its volatile read. It also forbids the compiler from caching the field in a register across iterations. It does not make compound operations atomic and says nothing about later writes to the referenced object. `final`: when a constructor finishes, its final fields are frozen; any thread that obtains the reference after the freeze — even through a data race — sees the correct values of final fields and, for objects and arrays reached through them, state at least as recent as the freeze. This requires that `this` does not escape during construction, and it covers only what is reached through final fields. It is what makes `String` and immutable collections safe to pass around without synchronisation.

**3.** x86 implements total store order: each core's stores drain to memory in program order, and the only visible reordering is that a store may be delayed past a later load on the same core. So if the compiled code stores `rules` and then `instance`, no other core can observe `instance` first. HotSpot's compilers happen, in practice, to emit those stores in source order, so the bug needed a compiler reordering that rarely occurs. Graviton (ARMv8) has a weakly ordered model: independent stores can become visible to other cores in either order, and loads can be reordered too, unless barriers or acquire/release instructions are used — which is what the JVM emits for `volatile` and at the end of constructors that write final fields. The same machine code order therefore no longer protects the racy reader. The flag bug was never hidden by x86; it is produced by the compiler, and the migration changed its timing at most. Saying "ARM is broken" or "x86 is safe" are both wrong: the program was incorrect under the specification on both.

**4.** Safe publication means the reference and the object's state become visible together. (a) Static initialiser or holder class: for static singletons; lazy with the holder. (b) `final` field of a properly constructed object, ideally an immutable object: for values and configuration snapshots; this is the strongest because it tolerates racy hand-off. (c) `volatile` field or `AtomicReference`: for references that are replaced at runtime, and for lazy instance fields. (d) A field guarded by a lock, with every read and write under the same lock: when the object is also mutated. (e) Hand-off through a thread-safe container or mechanism — `ConcurrentHashMap`, a `BlockingQueue`, submitting a task to an executor, `Thread.start`, completing a `CompletableFuture` — each of which provides the happens-before edge internally: for passing work between threads. JDK 25 additionally previews a stable-value API for lazily initialised constants (JEP 502); as a preview feature it falls under the policy in J10.

**5.** Layers, cheapest first. Static analysis in the build: SpotBugs reports double-checked locking and inconsistent synchronisation (for example its `DC_DOUBLECHECK` and `IS2_INCONSISTENT_SYNC` patterns), Error Prone has a double-checked-locking check and enforces `@GuardedBy` annotations, and IDE inspections cover non-volatile fields used in double-checked locking; verify the exact rule names against the tool versions in use. Targeted search for the two shapes: lazily assigned static or instance fields with a null check outside a lock, and loops conditioned on a non-volatile, non-final field with no synchronisation in the body. Dynamic testing: jcstress tests for the shared components, executed on ARM runners, plus running the existing concurrency tests on ARM under load. Review rules: shared mutable fields must be `final`, `volatile`, or documented as guarded by a named lock; no hand-written lazy initialisation without a reason. Finally, treat the architecture migration itself as a risk event: canary on ARM with error-rate comparison against x86 for services that have custom concurrency code.

### What a weak answer misses

- A happens-before explanation instead of "the object is half constructed because of reordering".
- That the stop-flag bug comes from JIT hoisting and exists on x86 too.
- That x86 hid the first bug by accident of store ordering and compiler habit, not by any guarantee.
- That `volatile` on the reference does not protect later in-place mutation, and `final` requires no `this` escape.
- The second racy read at `return instance`, and reading into a local.

Related: J22 (lock-free code depending on these guarantees), J24 (release versus volatile stores), J27 (publishing immutable snapshots), J34 (interrupt handling), J10 (preview API policy).

---

## J26 — `computeIfAbsent` froze the cache

### The 60-second answer

`ConcurrentHashMap.computeIfAbsent` runs the mapping function while holding the lock of the hash bin the key falls into. Putting a 3-second remote call inside it turns a nanosecond critical section into a 3-second one. Symptom one: any other key that hashes to the same bin — and any thread that must update that bin, including a resize — waits behind it, and because those waiters are request threads, the pool drains and unrelated requests stall. Symptom two: the loader, somewhere down its call chain, called back into the same map; when that touches the bin being computed the map detects it and throws `IllegalStateException: Recursive update` (on JDK 8 it could hang forever instead). Symptom three: the bin lock is a `synchronized` monitor, and on JDK 21 a virtual thread that blocks while holding a monitor, or blocks trying to enter one, pins its carrier; a handful of slow loads pinned every carrier and nothing in the service could run. The redesign: the map holds a future per key, inserted with a constant-time operation; the load runs outside any map lock; every waiter has its own deadline; failures are removed or briefly negatively cached.

### Mechanism from first principles

**What is locked.** A `ConcurrentHashMap` is an array of bins. Reads (`get`) are lock-free. Updates lock one bin by synchronising on its first node; for an empty bin, `computeIfAbsent` first installs a placeholder `ReservationNode` and synchronises on that. The mapping function is invoked inside that `synchronized` block.

```
table (n bins)
 [0] -> k7 -> k19
 [1] -> (ReservationNode)   <- T1 inside loadFromRemote("EURUSD"), holds monitor for 3 s
 [2] -> k4
 ...
 T2: computeIfAbsent("GBPJPY")  hashes to bin 1  -> BLOCKED on the monitor
 T3: put("XAUUSD", ...)         hashes to bin 1  -> BLOCKED
 T4: resize transfer reaches bin 1               -> BLOCKED; the resize cannot finish
 T5: get("GBPJPY")                               -> not blocked (lock-free), returns null
```

**How unrelated keys collide.** The probability that a given other key shares a bin is `1/n`. That sounds small for a big table, but: a map created with the default capacity has 16 bins until it grows; with `L` loads in flight the blocked fraction of the key space is about `L/n` (8 concurrent loads on 16 bins block roughly 40% of keys); and there is a subtler effect for keys that are already cached. `computeIfAbsent` has a lock-free fast path only when the key is the *first* node in its bin. A present key further down the chain takes the bin lock just to discover it is present — so a perfectly cached key can wait 3 seconds because a neighbour in its bin is being loaded.

**The three symptoms, one cause each.**

| Symptom | Direct cause | Amplifier |
|---|---|---|
| Unrelated keys stall | Bin monitor held for the 3 s load; same-bin keys and resizes wait | Small table; request pool drains behind the waiters |
| `Recursive update` | Loader re-enters the same map and reaches the bin being computed | Only detected for the same bin, so it appears hash-dependent |
| Whole service stops (JDK 21, virtual threads) | Monitor held or awaited pins the carrier thread | Carrier count equals CPU count, far smaller than the old pool |

**How the stall spreads.** Every blocked caller is a request thread. With a 200-thread pool and a dependency that is slow for all keys, threads accumulate behind bins faster than they are released; when the pool is exhausted, requests that never touch the cache queue as well. That is the "unrelated" stall operators see.

**Recursive update.** The map's bin lock is reentrant, so a mapping function that modifies the same map is not stopped by the lock; it corrupts the bin it is in the middle of updating. Since JDK 9 the map detects the cases it can: finding its own `ReservationNode` in the bin, or finding that the bin's chain changed underneath the outer call, and throws `IllegalStateException("Recursive update")`. Detection is best-effort and only for the same bin; recursion into a different bin is not detected and the documentation simply forbids it.

**Virtual threads on JDK 21.** A virtual thread normally unmounts from its carrier (a platform thread of the scheduler pool, one per CPU by default) when it blocks. On JDK 21–23 it cannot unmount while holding a monitor, and a virtual thread blocked *entering* a contended monitor also blocks its carrier. On an 8-CPU pod: eight virtual threads inside slow loaders, or queued on their bins, occupy all eight carriers for 3 seconds at a time. Every other virtual thread — health checks, unrelated endpoints — is runnable but has nothing to run on. JDK 24 (JEP 491) removed monitor pinning, which removes this amplifier but not the bin-lock problem.

### Diagnosis

1. **Thread dump during the stall.**

```bash
jcmd <pid> Thread.print > /tmp/td.txt
grep -c 'ConcurrentHashMap.computeIfAbsent' /tmp/td.txt
grep -B2 -A8 'waiting to lock' /tmp/td.txt | head -60
```

Expected: one thread `RUNNABLE` in a socket read with `ConcurrentHashMap.computeIfAbsent` below it in the stack and `- locked <0x...> (a java.util.concurrent.ConcurrentHashMap$ReservationNode)` (or `$Node`), and many threads `BLOCKED (on object monitor)` with `- waiting to lock` the same address. Several distinct lock addresses means several bins.

2. **With virtual threads**, the classic dump shows only carriers. Use `jcmd <pid> Thread.dump_to_file -format=json /tmp/vt.json` (J06), and on JDK 21 run with `-Djdk.tracePinnedThreads=full` in a test environment, or record the JFR event `jdk.VirtualThreadPinned`; the pinned stacks show the `computeIfAbsent` frame holding a monitor.
3. **Lock profile**: JFR `jdk.JavaMonitorEnter` events with multi-second durations whose monitor class is a `ConcurrentHashMap` node type.
4. **The recursion**: the `IllegalStateException` stack trace contains `computeIfAbsent` twice. Read upward from the inner one to find which code path re-enters the cache (follow-up 2).
5. **Correlate with the dependency**: cache load latency p99 at 3 s, and request-pool active threads at maximum, at the same moment. Without the slow dependency the design "works", which is why it survived until the incident.

### Fix

**Immediate mitigation:** take the remote call out of the mapping function, accepting duplicate loads for now.

```java
Price p = cache.get(key);
if (p == null) {
    p = loadFromRemote(key);            // outside any map lock; may run more than once per key
    Price prev = cache.putIfAbsent(key, p);
    if (prev != null) p = prev;
}
```

This removes all three symptoms at the cost of a possible stampede on a cold key, which a concurrency limit on the remote client contains. Add a client-side timeout well under 3 s.

**Durable fix: one future per key; nothing slow under a map lock.**

```java
public final class PriceCache {
    private final ConcurrentHashMap<String, CompletableFuture<Price>> map = new ConcurrentHashMap<>();
    private final Executor loadExecutor;          // bounded; dedicated to this dependency (J30, J31)
    private final Duration loadTimeout = Duration.ofMillis(800);
    private final Duration failureTtl  = Duration.ofSeconds(2);

    public PriceCache(Executor loadExecutor) { this.loadExecutor = loadExecutor; }

    public Price get(String key, Duration callerBudget) throws TimeoutException, ExecutionException, InterruptedException {
        CompletableFuture<Price> f = map.get(key);                 // lock-free
        if (f == null) {
            CompletableFuture<Price> mine = new CompletableFuture<>();
            f = map.putIfAbsent(key, mine);                        // bin lock held for nanoseconds
            if (f == null) {                                       // this caller owns the load
                f = mine;
                startLoad(key, mine);
            }
        }
        return f.get(callerBudget.toMillis(), TimeUnit.MILLISECONDS);   // each waiter has its own deadline
    }

    private void startLoad(String key, CompletableFuture<Price> promise) {
        CompletableFuture
            .supplyAsync(() -> loadFromRemote(key), loadExecutor)
            .orTimeout(loadTimeout.toMillis(), TimeUnit.MILLISECONDS)
            .whenComplete((price, error) -> {
                if (error == null) {
                    promise.complete(price);
                } else {
                    promise.completeExceptionally(error);          // all current waiters fail fast, together
                    CompletableFuture.delayedExecutor(failureTtl.toMillis(), TimeUnit.MILLISECONDS, loadExecutor)
                        .execute(() -> map.remove(key, promise));  // brief negative cache, then allow a retry
                }
            });
    }
}
```

Properties: the map never holds a lock during I/O; exactly one load per key at a time; a waiter that gives up does not cancel the load for the others; the load has its own timeout; a failure is shared with current waiters and remembered for two seconds so a broken dependency receives one call per key per two seconds, not one per request. Expiry and size bounds are still needed (store a timestamp with the value and replace on staleness, or use a library).

**In production I would use Caffeine's asynchronous cache** (`Caffeine.newBuilder()...buildAsync(loader)`), which implements this pattern with eviction, refresh and statistics. Note that Caffeine's *synchronous* loading cache computes inside the underlying map's compute method and so has the same long-load hazard; its documentation directs long-running loads to the asynchronous form.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Load inside `computeIfAbsent` | Exactly-once per key in one line | Bin lock held for the load; recursion hazard; pinning on JDK 21–23 | Only for cheap, pure, non-blocking functions |
| `get` then `putIfAbsent` | No lock during load; trivial | Duplicate loads on a cold or expired key | Cheap loads, or as an emergency mitigation |
| Future per key | Single flight, no lock during I/O, per-waiter deadlines | More code; must design failure and expiry | Slow or expensive loads |
| Caffeine `AsyncLoadingCache` | The above plus eviction, refresh-ahead, metrics | Dependency; asynchronous API to learn | Default for production caches |
| Striped locks per key (lock array) | Single flight with blocking style | Unrelated keys still share stripes; lock held during I/O | Legacy code where futures do not fit |
| Refresh-ahead / background refresh | Callers never wait for hot keys | Serves stale data; needs staleness bounds | Read-heavy data that tolerates seconds of staleness |

### How the fix itself can fail

- **Poisoned entry.** A failed future left in the map forever makes the key permanently fail. Guardrail: always remove or expire failures; the two-argument `remove(key, promise)` prevents removing a newer entry.
- **Self-wait.** A loader that requests its own key now waits on its own future: no exception, just a timeout. Guardrail: forbid cache access from loaders (pass required data in), and keep the caller deadline so it cannot hang.
- **Load executor starvation.** If loaders block waiting for other loads on the same bounded executor, this becomes J29. Guardrail: loaders must not call `get` on the cache; size and bound the executor per dependency.
- **Thundering herd on expiry.** If all entries are loaded at start they all expire together. Guardrail: jittered time-to-live and refresh-ahead.
- **Negative caching hides recovery.** Too long a failure time-to-live keeps serving errors after the dependency recovers. Guardrail: seconds, not minutes; distinguish "not found" (cacheable longer) from "failed" (short).
- **Unbounded growth.** A map of futures has no eviction. Guardrail: bounded size, and a gauge on entry count.

### Follow-ups

**1.** It locks one bin: the monitor of the bin's first node, or of a temporary reservation node if the bin was empty. It holds that monitor for the entire execution of the mapping function, plus the insertion. Everything that needs the same bin waits: other `compute*`, `put`, `remove`, `merge` on any key in the bin, `computeIfAbsent` for present keys that are not first in the bin, and the resize thread transferring that bin, which stalls the resize. `get` does not wait. The class documentation states the requirement directly: the computation should be short and simple and must not attempt to update other mappings of the map. A 3-second remote call violates the first part; the recursion violates the second.

**2.** The loader, directly or several calls down, uses the same cache: pricing a bundle that looks up component prices, a cross-rate computed from two other rates, a fallback that reads a default from the same map, or a client library with an interceptor that consults the cache. If the inner call lands in the bin the outer call has reserved or locked, the monitor lets it in (same thread, reentrant), and the map notices either its own reservation node or a modified chain and throws `IllegalStateException("Recursive update")`. On JDK 8 the same situation could spin forever inside the map. If the inner key is in a different bin, nothing is detected and the code appears to work, which is why the exception shows up only for some key combinations and table sizes — it is hash-dependent, so it looks random. The rule is absolute: a mapping function must not touch its own map.

**3.** Three things compound. The bin lock is a monitor, and on JDK 21 a virtual thread holding a monitor cannot unmount, so each in-flight load occupies a carrier for the full 3 seconds instead of releasing it during the socket wait. Threads waiting to enter the monitor also block their carriers rather than parking cheaply. And the carrier pool is tiny by design — one per available processor — where the old platform pool had hundreds of threads to absorb blocking. So the number of concurrent stalls needed to stop the whole JVM dropped from "pool size" to "CPU count". With platform threads the incident degraded the service; with virtual threads on 21 it halted it. On JDK 24 and later the virtual threads unmount in both cases, so carriers stay free, but callers are still queued behind a lock held across I/O.

**4.** The design in the Fix section. The key points: the map stores a `CompletableFuture` per key; insertion is `putIfAbsent` of an empty future, a constant-time operation, and the thread that wins the insertion starts the load; everyone else, concurrently or later, gets the same future, so there is one load per key however many callers arrive. The load runs on a bounded executor (or on the winner's own thread if it is a virtual thread) with a timeout shorter than the callers' budget. Add expiry with jitter, refresh-ahead for hot keys so callers rarely wait at all, a concurrency limit on the remote client as the final protection, and metrics for load latency, in-flight loads, hit ratio and waiters per load.

**5.** Waiters must never wait longer than their own request deadline, whatever the load does: each calls `get` with its remaining budget and maps a timeout to a fallback (stale value if one exists, otherwise a fast error). A waiter timing out does not cancel the shared load. When the load fails, all current waiters receive that failure immediately; they must not each retry in turn, which would convert one failure into a queue of sequential 3-second attempts. The failed future is kept for a short negative time-to-live so new arrivals fail fast and the dependency gets breathing room, then removed so the next caller triggers a fresh attempt. If a previous good value exists, serving it stale with a flag is usually better than failing. "Not found" is a successful result and can be cached normally; "error" is not. Combine this with a circuit breaker on the dependency so that sustained failure stops load attempts altogether.

### What a weak answer misses

- That present keys can also block, because the lock-free check covers only the first node of a bin.
- That the recursion error is hash-dependent and best-effort, so absence of the exception does not mean absence of recursion.
- The difference between JDK 21 (carrier pinned, service halts) and JDK 24+ (still a lock across I/O, but carriers free).
- Failure semantics: per-waiter deadlines, no sequential retries, short negative caching, removal of failed futures.
- That a popular caching library's synchronous loader has the same property.

Related: J01 and J04 (pinning and what JDK 24 changed), J06 (dumping virtual threads), J09 (timeouts that do not cancel work), J29 (starvation if loaders wait on loaders), J30 (executor for the loads), J02 (limiting concurrency to the dependency).

---

## J27 — The read-write lock that made reads slower

### The 60-second answer

A read lock is shared in the sense that many threads may hold it together, but acquiring it is a write. `ReentrantReadWriteLock` keeps the reader count in one integer, and every `readLock().lock()` and `unlock()` performs a compare-and-set on that integer. With 48 threads doing 2 million lookups per second, that is at least 4 million writes per second to a single cache line, which bounces between cores exactly like the contended counter in J23. The protected work — a map lookup of perhaps 20–50 ns — is far cheaper than the lock traffic around it, so the lock is 40% of the profile. Writers waiting seconds tells me something else: some reader holds the lock across slow work, and once a writer queues, new readers queue behind it, so the once-a-minute update is also a read stall. For data read two million times a second and written once a minute, the right design has readers write nothing: publish an immutable snapshot of the table through one `volatile` reference, let readers do a single volatile read, and let the rare writer build a new table off to the side and swap it in. Readers get a consistent point-in-time view and no lock exists to contend on.

### Mechanism from first principles

**What a read acquisition does.** `ReentrantReadWriteLock` is built on one 32-bit `state` word: the upper 16 bits count read holds, the lower 16 bits count write holds.

```
state:  [ readers: 16 bits | writer holds: 16 bits ]

readLock().lock():    loop { c = state; if (writer held by other) queue; CAS(state, c, c + (1 << 16)) }
                      + record this thread's hold count (thread-local HoldCounter;
                        also writes the shared firstReader / cachedHoldCounter fields)
readLock().unlock():  loop { c = state; CAS(state, c, c - (1 << 16)) }
```

Per lookup: two successful compare-and-sets on the same word, each needing exclusive ownership of its cache line, plus retries when another thread changed `state` in between, plus writes to the shared "last reader" cache field. None of this depends on a writer being present.

**The arithmetic.** 2,000,000 reads/s x 2 state updates = 4,000,000 ownership transfers per second for one line among 48 cores, before counting failed attempts. If a contended transfer costs 50–100 ns, the lock costs 100–200 ns per read against a lookup of 20–50 ns. The lock is three to ten times more expensive than what it protects, which is how it reaches 40% of total CPU in a service that also does other work. As with any contended line, adding cores makes it worse rather than better.

**Why writers wait seconds.** In the default non-fair mode a writer acquires only when the reader count is zero. Individual lookups are nanoseconds, so with short holds the count would hit zero constantly. A multi-second wait therefore means some reader holds the lock for seconds: a lookup wrapped around a downstream call, iteration over the whole table for an admin endpoint, or a read lock taken at the top of request handling. The lock has a heuristic to protect writers: if the thread at the head of the wait queue is a writer, newly arriving readers queue instead of barging (reentrant readers are still admitted). The consequence is the convoy:

```
t0      reader R1 takes the read lock, then calls a slow dependency (2 s)
t0+1ms  writer W arrives             -> queued (readers > 0)
t0+1ms  .. 2 s: every new reader     -> queued behind W, parked
t0+2s   R1 releases; W runs; then ~N parked readers are woken one after another
```

So the once-a-minute update produces a read outage as long as the slowest read hold, followed by a wake-up storm.

**What the alternative costs.** With an immutable snapshot behind a `volatile` field, a read is a load of the reference (the line stays in Shared state in all 48 caches, because nobody writes it between updates) followed by the lookup. No store, no ownership transfer, no queue.

### Diagnosis

1. **CPU profile**: `asprof -d 30 -e cpu <pid>`. Wide frames under `ReentrantReadWriteLock$ReadLock.lock` / `unlock`, specifically `Sync.tryAcquireShared`, `fullTryAcquireShared` and `tryReleaseShared`, with time in the compare-and-set. Time in `LockSupport.park` instead would indicate blocking, a different problem.
2. **Hardware view** where available: `perf c2c report` shows a top HITM line belonging to the lock's sync object (same technique as J23).
3. **Lock statistics** from the object itself, exported as gauges:

```java
lock.getReadLockCount();     // readers currently holding
lock.getQueueLength();       // threads waiting; spikes to dozens once a minute
lock.hasQueuedThreads();
```

4. **Find the long read hold.** Record JFR and look at `jdk.ThreadPark` events whose parked class is the lock's sync, around update times; then take a thread dump when `getQueueLength()` is high:

```bash
jcmd <pid> Thread.print -l | grep -B3 -A25 'ReentrantReadWriteLock'
```

The dump's "Locked ownable synchronizers" section lists write-lock owners only; read holders are not listed, so find them by stack: a thread that is past `readLock().lock()` and sitting in a socket read or a long loop is the culprit. Wrapping acquisition with a timer (hold-time histogram, with a stack sample when a hold exceeds 10 ms) finds it reliably.

5. **Measure the write side**: time from update requested to update applied. Seconds confirms the convoy; correlate with read p99 spikes at the same instants.

### Fix

**Immediate mitigation:** shrink the read critical section to the lookup only — copy the needed `Route` out and release before any I/O — and never hold the read lock across a call that can block. That removes the multi-second writer waits. It does not remove the per-read cache-line cost.

**Durable fix: immutable snapshot, volatile publication.**

```java
public final class RoutingTable {
    private volatile Map<String, Route> routes = Map.of();     // immutable; replaced, never mutated
    private final Object writeLock = new Object();             // serialises the rare writers

    public Route lookup(String key) {
        return routes.get(key);                                // one volatile read, then a plain lookup
    }

    /** Use one snapshot for a multi-step decision so all steps see the same version. */
    public Map<String, Route> snapshot() { return routes; }

    public void apply(Consumer<Map<String, Route>> change) {
        synchronized (writeLock) {                             // prevents lost updates between writers
            Map<String, Route> next = new HashMap<>(routes);   // copy: O(n), once a minute
            change.accept(next);
            validate(next);                                    // reject a bad table before anyone sees it
            routes = Map.copyOf(next);                         // publish atomically
        }
    }

    public void replaceAll(Map<String, Route> fresh) {
        validate(fresh);
        routes = Map.copyOf(fresh);
    }

    private static void validate(Map<String, Route> m) { /* invariants: no dangling targets, non-empty, ... */ }
}
```

`Route` must itself be immutable (a record with immutable components). The old table is reclaimed by the garbage collector once the last reader using it finishes; the collector plays the role that grace periods play in kernel read-copy-update.

**If the data cannot be copied** (very large, or updated often), use `StampedLock` with optimistic reads over fixed-shape state:

```java
private final StampedLock sl = new StampedLock();
private Route[] slots;                       // guarded by sl

Route lookup(int slot) {
    long stamp = sl.tryOptimisticRead();     // reads lock state; writes nothing
    Route[] local = slots;                   // copy what you need into locals
    Route r = (slot < local.length) ? local[slot] : null;
    if (!sl.validate(stamp)) {               // a writer intervened: fall back to a real read lock
        stamp = sl.readLock();
        try { r = slots[slot]; } finally { sl.unlockRead(stamp); }
    }
    return r;                                // use r only after validation
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `ReentrantReadWriteLock` | Familiar; reentrant; conditions on the write lock | Every read writes shared state; convoys behind writers | Long read sections (milliseconds) with moderate thread counts |
| `synchronized` / `ReentrantLock` | Simplest; often faster than a read-write lock for short sections | No read parallelism | Short critical sections, low core counts |
| Copy-on-write snapshot + `volatile` | Readers write nothing; consistent snapshots; no deadlock possible | O(n) copy and garbage per update; readers can use a slightly old version | Read-mostly data, small to medium size, infrequent updates — this scenario |
| Persistent (structurally shared) map | Snapshot semantics with O(log n) updates | Slower lookups than a flat hash map; library dependency | Large tables with frequent updates |
| `StampedLock` optimistic read | Readers write nothing in the common case; in-place updates | Not reentrant; validation discipline; unsafe over arbitrary collections | Small fixed-shape state updated often |
| `ConcurrentHashMap` | Lock-free reads, per-bin writes | No multi-key atomic view; updates visible one key at a time | Independent keys with no cross-key invariant |

### How the fix itself can fail

- **Mutable snapshot.** If anyone keeps a reference to the `HashMap` used for building, or `Route` has setters, readers see mutation without synchronisation. Guardrail: `Map.copyOf`, records, and no accessor that returns internals.
- **Two reads, two versions.** Code that calls `lookup` twice in one decision may straddle an update. Guardrail: take `snapshot()` once per request and pass it down.
- **Lost updates.** Two writers that each copy, modify and publish without coordination lose one change. Guardrail: the writer lock above, or a compare-and-set loop on an `AtomicReference`.
- **Copy cost grows.** A table that becomes millions of entries, or an update rate that becomes hundreds per second, turns copying into allocation pressure (large arrays can become humongous allocations under G1, J14). Guardrail: metric for copy time and table size; switch to a persistent structure or batch updates when it crosses a threshold.
- **Old snapshots retained.** A long-running task or a cache that holds an old snapshot keeps the whole old table alive. Guardrail: do not store snapshots in long-lived structures; watch live-set growth after updates.
- **Bad table published atomically to everyone.** Atomic swap means an invalid table is instantly global. Guardrail: validate before publishing, keep the previous snapshot for one-step rollback, version the table and log every swap.

### Follow-ups

**1.** The `state` word of the lock's synchronizer: the reader count is incremented on acquire and decremented on release, each by compare-and-set, and each requires the cache line in exclusive state. In addition the implementation tracks per-thread hold counts for reentrancy: a thread-local counter, plus shared fields that remember the first reader and cache the most recent reader's counter, which are also written by acquiring threads. So a "read" acquisition stores to shared memory several times. That is the root cause: reader-reader exclusion is absent logically but present physically, at the cache line.

**2.** *`StampedLock` optimistic read:* the reader loads a stamp, reads the data, and validates that no write occurred; in the common case it performs no store to shared memory, so it scales, and data is updated in place with no copying. The costs are discipline and restrictions (follow-up 5), and the data must be safe to read while being written. *Copy-on-write with a volatile reference:* readers perform one volatile load and then work on an immutable object; writers pay a full copy. Simplest to reason about and impossible to deadlock; cost is proportional to table size times update rate. *Read-copy-update (RCU) style snapshots:* the same idea generalised — readers traverse a version without locks, writers create a new version (possibly sharing unchanged structure) and publish it with one atomic pointer store, and old versions are reclaimed when no reader can still hold them. In Java the garbage collector does the reclamation, so copy-on-write is RCU with a full copy, and a persistent map is RCU with structural sharing. For 2 million reads a second and one write a minute I choose the plain copy-on-write snapshot.

**3.** Snapshot isolation at the granularity of the reference read. Each reader sees a table that was complete and valid at some instant: never a half-applied update, even one that changes many entries. A single lookup is linearizable with respect to the publication point. Readers that started before a swap may finish on the old version, so there is staleness bounded by the duration of the read operation; a thread never goes backwards, because the reference is volatile. Multi-step operations are consistent only if they use one captured snapshot. Writers do not get read-your-writes for free across threads until the publish completes, but after `apply` returns every subsequent `lookup` in any thread sees the new table. Across processes, each JVM swaps at its own time; that is a distribution question, not a locking one.

**4.** Non-fair mode (the default) maximises throughput but lets writers be delayed by continuously overlapping readers; the implementation mitigates it by making new readers queue when a writer is first in the queue, which protects the writer at the price of the convoy described above. Fair mode grants the lock in arrival order: writers are not starved, but every reader arriving while anyone is queued must enqueue and park, and throughput drops heavily because hand-offs go through thread parking. Neither setting touches the real problem here, which is the cost of an uncontended read acquisition and readers holding the lock too long. With a snapshot design the question disappears: writers never wait for readers and readers never wait for writers. With `StampedLock`, be aware that it does not strictly prefer either side and makes no fairness promise.

**5.** It is not reentrant: a thread that holds a stamp and tries to acquire again deadlocks with itself, and there is no ownership tracking to tell you. Stamps are values that must be passed to the matching unlock; a wrong or reused stamp throws or corrupts the lock state. Optimistic reads require a strict pattern: read fields into locals, validate, and only then use the values; code that acts before validating can see torn state, follow a stale index out of bounds, or loop forever if it traverses a structure being modified — so optimistic reads over a `HashMap` or linked structure are unsafe. No side effects may occur inside the optimistic section. Read and write locks do not support `Condition`s the way `ReentrantLock` does, the basic `readLock()` and `writeLock()` are not interruptible (use the `Interruptibly` variants), and early JDK 8 releases had a bug where interrupting a waiting thread could cause high CPU. Lock conversion (`tryConvertToWriteLock`) can fail and needs a fallback path. It is a tool for a small, well-reviewed class, not a general replacement.

### What a weak answer misses

- That acquiring a read lock writes shared memory, so read-mostly does not mean read-scalable.
- That multi-second writer waits point to a long read hold, and that a queued writer blocks new readers.
- A stated consistency model for the snapshot design, including the "one snapshot per operation" rule.
- Writer coordination: without it, copy-on-write loses updates.
- That optimistic reads are unsafe over arbitrary collections.

Related: J23 (cache-line contention), J25 (safe publication through a volatile reference), J26 (locks held across I/O), J28 (single writer plus immutable snapshots for reference data), J14 (large copies as humongous allocations).

---

## J28 — Single writer or lock-free: design a sequencer

### The 60-second answer

I choose one writer thread per shard, fed by ring buffers, with instruments partitioned across shards. The requirement that decides it is not throughput but determinism: strict per-instrument ordering and replay from a journal mean the state must be a pure function of an ordered input log. A single thread consuming a sequenced log gives that by construction. Many writers on a `ConcurrentSkipListMap` give an order decided by thread scheduling, which a journal cannot reproduce unless every operation is first given a global sequence — at which point a sequencer has been built anyway and the concurrent map adds nothing but contention. Matching is also a multi-step read-modify-write across price levels, not a single map operation, so the "lock-free" proposal needs a lock per instrument regardless. Capacity is not a concern: a matching step is a few hundred nanoseconds, so one core handles millions of orders per second against a requirement of 500,000. The engineering effort goes into what surrounds the writer: journaling and replication on separate consumers of the same ring so disk never blocks matching, bounded buffers with explicit rejection as backpressure, an allocation-free hot path so garbage collection cannot break the 1 ms p99, and snapshots plus replay for recovery.

### Mechanism from first principles

**The single-writer principle.** If exactly one thread ever mutates a piece of state, that state needs no locks, no compare-and-set retries and no memory barriers beyond the hand-off; its cache lines stay owned by one core; and the order of mutations is the order of that thread's input. It removes contention (J23), false sharing on the data (J24), ABA hazards (J22), lock-ordering deadlocks (J32) and, most importantly here, non-determinism.

```
 gateways (N threads)                 shard k: one pinned thread
 validate, risk pre-check     +-----------------------------------------+
        |   |   |             |  input ring (multi-producer, bounded)   |
        v   v   v             |   seq: 101 102 103 104 ...              |
   [ claim sequence, write ]->|                                         |
                              +----+----------------+---------------+---+
                                   |                |               |
                              journaller       replicator      (both run in parallel,
                              batch + fsync    to standby       each tracks its own cursor)
                                   |                |
                                   +----- gate -----+
                                          |  matching may process seq s only when
                                          v  journalled(s) and replicated(s)
                                   +-------------+
                                   |  matcher    |  order books for instruments in shard k
                                   |  (1 thread) |  plain arrays / maps, no locks
                                   +------+------+
                                          v
                                   output ring -> market data, execution reports, downstream
```

**Capacity arithmetic.** 500,000 orders/s is a 2 µs budget per order if a single thread handled everything. A matching operation on a cache-friendly book costs roughly 100–500 ns, so one thread can process 2–10 million per second; utilisation at the target load is 5–25%. At that utilisation queueing delay is negligible and the latency tail is determined by stalls, not by service time. Sharding by instrument is therefore for isolation and headroom (a hot instrument cannot delay others; shards map to cores) rather than because one thread cannot keep up.

**Where the tail comes from.** With service times under a microsecond and a 1 ms p99 target, the threats are: a garbage-collection pause (a 10 ms young pause delays every order that arrives during it and the backlog behind them); a journal `fsync` that occasionally takes milliseconds; the thread being descheduled or migrated; page faults on first touch of memory; and bursts. The design must address each one explicitly.

**Latency budget for one order (target p99 under 1 ms).**

| Stage | Typical | What blows it up | Control |
|---|---|---|---|
| Gateway decode, validate, claim slot | 1–5 µs | Allocation, contended claim | Pre-allocated slots, one ring per shard |
| Wait for journal batch + `fsync` | 20–200 µs (device-dependent) | Slow or shared disk, tiny batches | Dedicated device, group commit, latency histogram |
| Wait for replica acknowledgement | 50–300 µs (network-dependent) | Cross-zone hop, slow standby | Same-zone standby for the synchronous copy |
| Match | 0.1–0.5 µs | Cache misses, deep books | Array-backed price levels, no pointer chasing |
| Publish output | 1–5 µs | Slow consumer on the output ring | Bounded ring, consumer lag alert |
| Unplanned stall | 0, or milliseconds | Collection pause, descheduling, page fault | Allocation-free path, pinned cores, pre-touched heap |

The figures are orders of magnitude to be replaced by measurement; the point is that durable I/O and stalls consume the budget, and matching itself is a rounding error.

**Why the skip-list proposal fails the requirements.** (1) Two writer threads inserting orders for one instrument are ordered by which compare-and-set wins — not reproducible. Replaying the journal on a standby would produce different fills. (2) Matching an incoming order reads the best opposing levels, reduces or removes resting orders and possibly inserts the remainder; that sequence is not atomic on a concurrent map, so a per-instrument lock is needed anyway. (3) Skip lists chase pointers and allocate a node per entry, which is slow on the cache and feeds the collector. (4) Contended compare-and-sets burn cores as writers are added.

### Diagnosis

This is a design question, so "diagnosis" means how I would prove the design meets its targets and find out when it does not.

1. **Latency measured correctly.** Timestamp at gateway receipt and at output publication; record in an HdrHistogram; generate load at a fixed arrival rate so that stalls are not hidden by coordinated omission. Report p50, p99, p99.9 and maximum per stage: gateway to ring, ring wait, journal, match, output.
2. **Ring occupancy** per shard (producer sequence minus matcher sequence) as a gauge and histogram. Sustained occupancy above a few percent means the consumer is behind; occupancy hitting capacity means rejections are occurring.
3. **Journal latency**: histogram of batch size and `fsync` duration. The journal is usually the first stage to break the tail.
4. **Garbage collection**: `-Xlog:gc*,safepoint` and allocation rate from JFR. Target for the matcher thread is zero allocation in steady state; verify with JFR allocation events filtered to that thread, or async-profiler in allocation mode.
5. **Scheduling interference**: per-thread context switches and migrations (`pidstat -w -t -p <pid> 1`, `perf sched`), and CPU throttling counters if running in containers (J20).
6. **Determinism test**, run continuously: replay a production journal into a fresh instance and compare a hash of the resulting books and of the output stream with the primary's. Any difference is a release blocker.

### Fix

The architecture, stated as decisions.

1. **Partition** by instrument: `shard = hash(instrumentId) % shards`, with an explicit override table so a hot instrument can have its own shard. All orders for an instrument go through one ring and one thread, which gives strict per-instrument order.
2. **Input ring per shard**: pre-allocated, bounded, multi-producer single-consumer. Gateways claim a sequence and write the order into a pre-allocated slot (no allocation).
3. **Journal and replicate before matching, in parallel.** The journaller and the replicator are independent consumers of the ring; the matcher is gated on the minimum of their cursors. Disk and network run concurrently with each other and are batched, and the matcher never performs I/O.
4. **Matcher**: single thread, pinned to an isolated core, busy-spinning or yielding according to the latency budget. No locks, no clock reads, no randomness; time and any external data arrive as input events.
5. **Output ring**: results are published to consumers that send execution reports and market data. Outputs carry the input sequence so downstream can deduplicate after failover.
6. **Recovery**: periodic snapshots taken by a replica (never by the primary's hot thread), plus replay of the journal after the snapshot's sequence.

```java
/** One instance per shard; run() executes on a single dedicated thread. */
final class ShardLoop implements Runnable {
    private final OrderRing input;                 // pre-allocated slots, multi-producer / single-consumer
    private final Cursor journalled, replicated;   // published by the journaller and replicator threads
    private final OrderBooks books;                // plain, non-thread-safe structures: one writer
    private final OutputRing output;
    private long next;                             // next sequence to process
    private volatile boolean running = true;

    @Override public void run() {
        while (running) {
            long safe = Math.min(journalled.get(), replicated.get());   // durable AND replicated
            if (next > safe) { Thread.onSpinWait(); continue; }
            for (; next <= safe; next++) {                              // drain a batch
                OrderEvent e = input.slot(next);                        // no allocation
                books.apply(e, output);                                 // deterministic: f(state, event)
            }
            output.publishUpTo(next - 1);
        }
    }
}

/** Gateway side: never block the caller; a full ring is an explicit rejection. */
boolean submit(OrderRequest r) {
    long seq = input.tryClaim();
    if (seq < 0) { rejected.increment(); return false; }   // backpressure -> "system busy" to the client
    input.slot(seq).copyFrom(r);
    input.publish(seq);
    return true;
}
```

**What I would not do.**

- Put `fsync`, a network send, logging to disk or a metrics call that can block on the matcher thread.
- Use an unbounded queue in front of the matcher: it converts overload into unbounded latency and then into memory exhaustion.
- Let two shards share mutable state "just for risk limits"; that reintroduces locks and breaks replay.
- Read the system clock inside matching; time is an input event stamped by the sequencer.
- Run the matcher under a container CPU limit or on a core shared with other threads (J20).

`OrderRing`, `Cursor` and `OutputRing` stand for a ring-buffer library such as the LMAX Disruptor or JCTools queues; I would not hand-write them (J22, J24).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Single writer per shard + rings | Determinism, no locks, cache-friendly, simple recovery | One core per shard is the ceiling for an instrument; cross-shard operations need a protocol | Ordered, replayable state machines — this case |
| Many writers on concurrent structures | Uses all cores without partitioning | Non-deterministic order, contention, per-instrument locks still needed | Independent, commutative updates with no ordering requirement |
| Lock per instrument, thread pool | Simple to write | Order depends on lock acquisition; context switches in the tail; replay still needs a sequence | Low rates, relaxed latency |
| Journal before matching (gated) | Nothing is matched that could be lost | Latency includes batch wait plus `fsync` | Financial correctness requirements |
| Journal asynchronously after matching | Lowest latency | A crash can lose acknowledged trades unless replication covers it | Only with synchronous replication to a second machine as the durability mechanism |
| Busy-spin consumers | Lowest wake-up latency | A core at 100% per spinning thread; hostile to shared hosts and CPU limits | Dedicated hardware |

### How the fix itself can fail

- **The single thread stalls.** Any pause on the matcher — collection, page fault, descheduling — delays every instrument in the shard. Guardrails: allocation-free path, pre-touched memory, isolated and pinned cores, no CPU limit throttling, a watchdog on matcher progress.
- **Slow journal fills the ring.** If the disk slows, the gate holds the matcher, the ring fills and gateways reject. That is the intended behaviour, but it must be visible: alert on occupancy and rejection rate, and provision the journal device for worst-case `fsync`.
- **Hot shard.** One instrument takes most of the flow and saturates its core. Guardrail: per-instrument rate metrics and the ability to move instruments between shards at a controlled point (drain, snapshot, reassign).
- **Hidden non-determinism.** Iterating a `HashMap` whose order depends on identity hash codes, reading the clock, using floating-point differently across CPU types, or depending on configuration not captured in the log all break replay. Guardrail: the continuous replay-and-compare test; time and configuration as journalled events.
- **Poison event.** A message that makes the matcher throw will throw again on every replay and on the standby. Guardrail: validate at the gateway, catch at the event boundary, record and skip deterministically (the skip decision must itself be deterministic), and stop the shard rather than diverge.
- **Duplicate outputs after failover.** The new primary may re-emit results the old one already sent. Guardrail: sequence numbers on outputs and idempotent consumers.

### Follow-ups

**1.** Only one thread ever writes a given piece of mutable state; other threads communicate with it by messages. It removes mutual exclusion and its costs (lock acquisition, parking, convoys), compare-and-set retry loops, the memory barriers and cache-line transfers of shared writes, and whole classes of bugs — deadlock, ABA, lost updates, visibility errors. It also removes ordering ambiguity: the order of state transitions is the order of the input queue, which can be recorded. What it does not remove is the need for a concurrent hand-off structure at the boundary, which is where the ring buffer comes in and where all the remaining concurrency care is concentrated.

**2.** By partitioning the state and pipelining the stages. Partition: instruments are independent, so each shard owns a disjoint set and runs on its own core; throughput scales with shards as long as load is spread. Pipeline: decoding, validation and risk pre-checks happen in parallel on gateway threads before the sequencer; journaling, replication, matching and output encoding are separate stages on separate cores connected by rings, each a single writer of its own state. Shared reference data (instrument definitions, limits) is read-mostly and published as immutable snapshots (J27). Operations that span shards, such as an account-wide exposure limit, are handled by pre-allocating budget to shards or by a preceding risk stage that is itself a single writer, rather than by sharing mutable state between matchers.

**3.** Beside the hot path, not in it. Journaller and replicator consume the same input ring as the matcher, concurrently with each other; each batches whatever has accumulated (group commit) and advances a cursor after its write is durable or acknowledged. The matcher processes an event only when both cursors have passed it, so no acknowledged result depends on an event that could be lost, yet the matcher thread never waits inside an I/O call — it just sees a lower "safe" sequence for a while. Under load, batches get larger and per-event cost falls, which is the right shape. Outputs can be released when matched because the inputs that produced them are already durable and replicated; a restarted or standby node regenerates identical outputs from the log. Snapshots are taken from a replica so the primary never pauses to serialise its state.

**4.** A stop-the-world pause is a stall of the single writer, and at 500,000 orders per second a 10 ms pause delays 5,000 orders directly, plus the time to drain the backlog. Allocation also costs cache locality. Options, in order of preference for this target: make the hot path allocation-free — pre-allocated ring slots, mutable flyweight events, primitive-keyed collections, object pools that are safe precisely because one thread owns them — so that collections are rare and, with a small live set, short; size the young generation so that any collection falls outside trading bursts; or use a concurrent collector such as generational ZGC to keep pauses under a millisecond, accepting its CPU cost and the allocation-stall risk if the allocation rate is high (J15). Also pre-touch the heap (`-XX:+AlwaysPreTouch`) to avoid page faults, and watch non-GC safepoints (J17). "Zero garbage" is a discipline that needs a test: an allocation profile of the matcher thread in CI.

**5.** When the work does not partition and ordering does not matter. Examples: statistics and counters updated from every thread (striped adders, J23); read-mostly shared data where readers vastly outnumber writers (snapshots, J27); caches and sets with independent keys where operations commute; work whose per-operation cost is large compared with coordination cost, so serialising it through one thread would waste cores; and cases where the hand-off itself would dominate, such as a tiny operation that would otherwise need a queue hop per call. It can also win when one partition is unavoidably hot and its operations are independent enough to run concurrently. In all those cases there is no requirement for a reproducible total order. As soon as there is — as in this matching engine — the single writer wins on correctness before performance is even discussed.

### What a weak answer misses

- Determinism and replay as the deciding requirement, not raw throughput.
- That matching is a multi-step update, so a concurrent map does not make it atomic.
- Journaling and replication as parallel consumers gating the matcher, instead of I/O on the hot thread.
- Backpressure as bounded rings with explicit rejection.
- The capacity arithmetic showing the tail is governed by stalls (collection, `fsync`, scheduling), not by service time.

Related: J22 (hazards of hand-written lock-free code), J23 and J24 (cache-line effects the design avoids), J27 (snapshots for reference data), J15 and J17 (pauses and stalls), J20 (CPU limits and pinned threads), J32 (removing multi-lock designs with a single writer).

---

## J29 — A pool that deadlocks without any locks

### The 60-second answer

This is thread-starvation deadlock. The 16 worker threads are a resource; each parent report task holds one while it waits in `future.get()` for sub-queries that can only run on one of those same 16 threads. Once 16 parents are running, every thread is held by a task waiting for work that is sitting in the queue with no thread left to run it. Nothing will ever change, so it is a true deadlock — but the resource is a pool slot, not a monitor, so the JVM's detector, which only understands threads waiting for locks owned by other threads, sees 16 idle-looking parked threads and reports nothing. The rule: a task must never block waiting for another task that needs a slot from the same bounded pool. Making the pool bigger only moves the threshold. The structural fixes are to separate parent and child execution, to compose without blocking, or to stop making threads the scarce resource (a virtual thread per task) and put the concurrency limit on the real resource, the database. And every `get()` gets a timeout, so that a design error becomes an error message instead of a hang.

### Mechanism from first principles

```java
ExecutorService pool = Executors.newFixedThreadPool(16);

Report build(ReportRequest req) throws Exception {
    return pool.submit(() -> {                                   // parent: takes 1 of 16 threads
        List<Future<Part>> parts = new ArrayList<>();
        for (Query q : req.queries())                            // 4 sub-queries
            parts.add(pool.submit(() -> run(q)));                // children queued on the SAME pool
        List<Part> done = new ArrayList<>();
        for (Future<Part> f : parts) done.add(f.get());          // parent blocks, still holding its thread
        return assemble(done);
    }).get();
}
```

The four Coffman conditions for deadlock all hold, with "pool thread" as the resource: mutual exclusion (a thread runs one task), hold and wait (the parent holds its thread while waiting for children), no preemption (the executor cannot take a thread back from a blocked task), and circular wait (parents wait for children; children wait for a thread; threads are held by parents).

```
16 report requests arrive in a burst. The queue is FIFO, so all 16 parents are ahead of any child.

threads:  T1 ... T16  each dequeues a parent P1 ... P16
          each parent submits 4 children            -> queue = 64 child tasks
          each parent calls f.get()                 -> T1 ... T16 parked in FutureTask.get

running parents: 16     free threads: 0     queued children: 64     progress: none, forever
```

**It degrades before it dies.** With 12 concurrent reports, 12 threads are held by parents and only 4 run the 48 queued children: the pool that was sized for 16 concurrent queries delivers 4. Latency climbs steeply as concurrency approaches 16, which lengthens the time parents hold threads, which raises concurrency — a positive feedback that carries the system to the cliff. And because parents queue ahead of their own children, a single burst of 16 submissions is enough even if average load is low.

**Why a bigger pool is not a fix.** With `N` threads the hang occurs at `N` concurrent parents. To be safe by sizing alone you would have to cap concurrent parents at `P` and provide at least `P + 1` threads for liveness, or `P x (1 + 4)` threads for the children to run in parallel. With 16 threads that is 3 concurrent reports at full parallelism. Sizing is a bound you must then enforce with a second mechanism, which is a sign the structure is wrong.

### Diagnosis

1. **Thread dump**: `jcmd <pid> Thread.print -l`. All 16 pool threads show the same shape:

```
"pool-1-thread-7" #41 prio=5 ... waiting on condition
   java.lang.Thread.State: WAITING (parking)
        at jdk.internal.misc.Unsafe.park(Native Method)
        - parking to wait for <0x00000007a1c3e2b8> (a java.util.concurrent.FutureTask)
        at java.util.concurrent.locks.LockSupport.park(LockSupport.java)
        at java.util.concurrent.FutureTask.awaitDone(FutureTask.java)
        at java.util.concurrent.FutureTask.get(FutureTask.java)
        at com.example.ReportService.lambda$build$1(ReportService.java:42)
        at java.util.concurrent.FutureTask.run(FutureTask.java)
        at java.util.concurrent.ThreadPoolExecutor.runWorker(ThreadPoolExecutor.java)
        at java.util.concurrent.ThreadPoolExecutor$Worker.run(ThreadPoolExecutor.java)
```

The tell is `FutureTask.get` *above* `ThreadPoolExecutor.runWorker` on the same pool's threads: a worker waiting on a future. Each thread parks on a different `FutureTask` address, and no "Found one Java-level deadlock" section appears.

2. **Pool counters**, from JMX or a debug endpoint:

```
getActiveCount()        = 16      (= getMaximumPoolSize())
getQueue().size()       = 64      (and not decreasing)
getCompletedTaskCount() = constant across samples
```

Active equals maximum, queue non-empty, completions flat: starvation deadlock. A slow downstream would show completions still ticking and threads in socket reads.

3. **Two dumps ten seconds apart** are identical. That separates a deadlock from slowness.
4. **Confirm the submission path** in code: the same executor instance is used by the task and inside the task. In dependency-injected code this is often invisible — one shared `@Async` executor or a "common" executor bean reached through two layers.

### Fix

**Immediate mitigation:** restart to clear the hang, then deploy two guards that make the failure bounded: a timeout on every `get`, and a cap on concurrent parents below the pool size.

```java
private final Semaphore parents = new Semaphore(8);            // at most 8 of 16 threads held by parents

Report build(ReportRequest req) throws Exception {
    if (!parents.tryAcquire(200, TimeUnit.MILLISECONDS))
        throw new RejectedExecutionException("report capacity");   // surface as 503 with Retry-After
    try {
        return pool.submit(() -> buildOnPool(req)).get(30, TimeUnit.SECONDS);
    } finally {
        parents.release();
    }
}
```

**Durable fix A — do not block: compose.** The parent does not occupy a thread while children run.

```java
CompletableFuture<Report> build(ReportRequest req) {
    List<CompletableFuture<Part>> parts = req.queries().stream()
        .map(q -> CompletableFuture.supplyAsync(() -> run(q), queryPool))
        .toList();
    return CompletableFuture.allOf(parts.toArray(CompletableFuture[]::new))
        .thenApply(v -> assemble(parts.stream().map(CompletableFuture::join).toList()))  // all complete: join does not block
        .orTimeout(30, TimeUnit.SECONDS);
}
```

**Durable fix B — a thread per task, limit the real resource.** On JDK 21 or later the parent and children each get a virtual thread; blocking in `get` unmounts the virtual thread instead of consuming a scarce one. The bound moves to where capacity actually is: database connections.

```java
private final Semaphore dbPermits = new Semaphore(16);         // matches the query capacity we are allowed

Report build(ReportRequest req) throws Exception {
    try (ExecutorService perTask = Executors.newVirtualThreadPerTaskExecutor()) {
        List<Future<Part>> parts = new ArrayList<>();
        for (Query q : req.queries()) {
            parts.add(perTask.submit(() -> {
                dbPermits.acquire();                           // only leaf work holds a permit
                try { return run(q); } finally { dbPermits.release(); }
            }));
        }
        List<Part> done = new ArrayList<>();
        for (Future<Part> f : parts) done.add(f.get(30, TimeUnit.SECONDS));
        return assemble(done);
    }                                                          // close() waits for the subtasks
}
```

The parent holds no permit while it waits, so the cycle cannot form. Structured concurrency expresses the same thing with cancellation on failure (J09); it is still a preview API in JDK 25.

**Durable fix C — separate pools by level.** A coordinator pool for parents and a query pool for children. Parents can then never exhaust the threads children need. It is the smallest change to legacy code, at the cost of threads that do nothing but wait.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Bigger single pool | Nothing structural; moves the threshold | Hang returns at higher load; more threads and memory | Never as the fix |
| Cap parents + timeouts | Bounded failure today, minimal change | Reduced throughput; still a fragile coupling | Immediate mitigation |
| Separate parent and child pools | Removes the cycle; simple to reason about | Parent threads idle while waiting; two pools to size; breaks again if a third level is added on either pool | Legacy blocking code |
| Non-blocking composition | No thread held while waiting; scales | Callback style, harder stack traces, timeouts do not cancel work (J09) | Asynchronous codebases |
| Virtual thread per task + semaphore at the leaf | Blocking code stays readable; limit sits on the real resource | Needs JDK 21+; deadlock returns if a parent holds a permit or connection its children need | New code on modern JDKs |
| `ForkJoinPool` with join | Workers help or get compensated while joining | Only for joins and managed blockers; compensation can create many threads | CPU-bound divide and conquer |

### How the fix itself can fail

- **The cycle reappears one level down.** With separate pools, a child that itself fans out to the child pool recreates the bug. Guardrail: the rule is per pool — no task waits on a task submitted to its own pool — and it is checked in review and by the detector below.
- **The cycle reappears at another bounded resource.** A parent that holds a database connection (open transaction) while its children need connections from the same pool deadlocks the connection pool in exactly the same way. HikariCP's sizing guidance gives the bound: pool size at least `threads x (connections held per thread − 1) + 1`. Guardrail: parents do not hold a connection across the fan-out.
- **Timeouts without cancellation.** A parent that times out leaves its children queued and running, consuming capacity for a result nobody wants. Guardrail: cancel children on timeout (`future.cancel(true)`), or use scopes that do it.
- **Unbounded virtual threads overload the database.** Removing the pool removes the accidental limit (J02). Guardrail: the leaf semaphore, sized from database capacity, with a bounded wait.
- **Compensation storms.** Moving to `ForkJoinPool` and blocking in managed blockers can spawn hundreds of spare threads. Guardrail: do not use it for I/O fan-out.

### Follow-ups

**1.** The JVM's detector (`ThreadMXBean.findDeadlockedThreads`, which also produces the "Found one Java-level deadlock" text in a thread dump) builds a wait-for graph between threads: thread X is blocked on a monitor or an ownable synchronizer (such as a `ReentrantLock`) whose owner is thread Y. It reports cycles in that graph. Here each thread is parked on a `FutureTask`, which is not a lock and has no owning thread: the thing that would complete it is a `Runnable` sitting in a queue, not a thread. There is no edge from the waiting thread to any other thread, so there is no cycle to find. The dependency "this future needs a free worker, and the workers are all waiting" exists only at the level of the executor's design, which the JVM does not model. The same blindness applies to semaphores, latches, condition waits and connection pools.

**2.** *Bigger pool:* does not remove the cycle; the hang moves to a higher concurrency and arrives with more threads to diagnose. *Separate pools:* removes the cycle between levels with minimal code change; costs idle waiting threads and two sizes to tune, and must be kept acyclic as the code evolves. *`ForkJoinPool`:* designed for tasks that wait for subtasks — a joining worker runs pending subtasks itself or the pool adds a compensating thread — so the pure-join case is live; but it is intended for CPU-bound decomposition, its helping only applies to `ForkJoinTask` joins and managed blockers, and blocking I/O inside it is not compensated. *Non-blocking composition:* removes hold-and-wait entirely, since no thread is held while waiting; the cost is asynchronous style and the need to handle timeouts and cancellation explicitly. On a modern JDK I would add a fifth and prefer it for blocking code: one virtual thread per task with the limit on the database. For this report service: virtual threads plus a leaf semaphore if on JDK 21+, otherwise composition or two pools.

**3.** A `ForkJoinPool` tries to keep `parallelism` threads runnable. When a worker calls `join` (or `get`) on a `ForkJoinTask`, it first tries to help: run the task itself if it is still in its own queue, or run tasks from the worker that stole it. If it must really block, or when code blocks through the `ForkJoinPool.ManagedBlocker` interface (which `CompletableFuture.get`/`join` and `Phaser` use internally), the pool may activate or create a spare thread to compensate. Where it stops: (a) only those cases are known to the pool — a plain socket read, `Thread.sleep`, a monitor, or `FutureTask.get` on another executor's future is invisible, and the worker is simply lost while it blocks; (b) there is a limit on extra threads — 256 spares for the common pool by default (`java.util.concurrent.ForkJoinPool.common.maximumSpares`), or the `maximumPoolSize` given to the full constructor — and beyond it a `RejectedExecutionException` ("Thread limit exceeded replacing blocked worker") is thrown unless a `saturate` predicate allows continuing short-handed; (c) each compensating thread is a real platform thread with a stack, so heavy blocking turns starvation into thread explosion; (d) helping executes other tasks on the joining thread's stack, which can deepen stacks and surprise code that relies on thread-locals.

**4.** Three layers. Metrics: export active count, pool size, queue size and completed-task count for every executor, and alert on "active = max AND queue > 0 AND completion rate = 0 for 30 s". Better than queue size is queue *time*: a canary task submitted every few seconds that records how long it waited to start; a canary that has not run within its threshold fires the alert and triggers an automatic thread dump. A watchdog in code:

```java
long[] lastCompleted = { pool.getCompletedTaskCount() };
watchdog.scheduleAtFixedRate(() -> {
    try {
        long completed = pool.getCompletedTaskCount();
        boolean saturated = pool.getActiveCount() >= pool.getMaximumPoolSize() && !pool.getQueue().isEmpty();
        if (saturated && completed == lastCompleted[0]) {
            stalls.increment();
            log.error("executor {} made no progress in 10s; dumping threads", name);
            dumpThreads();                               // e.g. ThreadMXBean.dumpAllThreads(true, true)
        }
        lastCompleted[0] = completed;
    } catch (Throwable t) { log.error("watchdog failed", t); }   // a throwing periodic task is silently cancelled (J33)
}, 10, 10, TimeUnit.SECONDS);
```

The watchdog must run on its own thread, never on the pool it watches. Prevention: wrap executors so that a task which calls `get` on a future of the same executor from one of its own worker threads logs or throws in test environments (a thread-local "current executor" marker makes this a ten-line check), and make the liveness probe independent of the saturated pool so the orchestrator can restart a hung instance (with the caveats in J05).

**5.** It removes this instance, not the class. With a virtual thread per task, threads are no longer a bounded resource: a parent blocked in `get` unmounts and costs a few kilobytes, and children always get a thread. But the deadlock is about any bounded resource held while waiting for someone who needs the same resource. If concurrency is limited by a semaphore that the parent acquires and the children also need, or the parent holds a database connection from a 16-connection pool while children request connections, or someone "limits" virtual threads by running them through a fixed pool of 16 (J07), the identical hang returns — and it is harder to see, because a standard thread dump does not list virtual threads (J06) and the detector is as blind as before. On JDK 21–23 there is an extra variant: virtual threads pinned by `synchronized` while waiting can exhaust the carrier pool (J01). The invariant survives the technology change: acquire limited resources at the leaf, hold them for the shortest time, and never while waiting for other work.

### What a weak answer misses

- Naming the resource: the pool slot is what is held and waited for, which is why no lock appears in the dump.
- That throughput collapses before the hang (12 parents leave 4 threads for 48 children) and that a burst suffices.
- That a bigger pool only moves the threshold, and the arithmetic that shows it.
- The same cycle on connection pools and semaphores, including after a move to virtual threads.
- Detection by absence of progress (completions flat, canary delay), since the JVM will not report it.

Related: J30 (shared common pool), J31 (executor queueing and rejection), J09 (cancellation and structured concurrency), J02 and J07 (limits with virtual threads), J06 (dumps that include virtual threads), J32 (lock deadlock and livelock), J33 (periodic tasks that die silently).

---

## J30 — One blocking call in the common pool

### The 60-second answer

What is shared is `ForkJoinPool.commonPool()`: one JVM-wide pool used implicitly by parallel streams, by `CompletableFuture` async methods called without an executor, and by libraries that default to it — which is how "unrelated" cache refreshes were caught. It is sized for CPU-bound work: parallelism is available processors minus one, minimum one. On a 2-CPU pod that is a single worker thread. It was never meant to block, so one 10-second remote call occupies 100% of the pool's capacity for 10 seconds, and everything queued behind it waits in an unbounded queue. The exact failure depends on the JDK: on JDK 25 `supplyAsync` without an executor always uses the common pool, so all async work in the service serialises behind that one worker; on JDK 24 and earlier, when common-pool parallelism is 1, `CompletableFuture` instead starts a new platform thread per task, so the remote calls explode into unbounded threads while parallel streams and library tasks still starve on the single worker. Either way the cause is the same: blocking I/O on an implicit, shared, CPU-sized executor. The restructuring is an explicit executor taxonomy — CPU pool, per-dependency I/O execution with concurrency limits and timeouts, nothing blocking on the common pool — and tooling that makes the implicit default impossible to use by accident.

### Mechanism from first principles

**How big.** The common pool is created at first use with

```
parallelism = max(1, Runtime.getRuntime().availableProcessors() − 1)
```

unless `-Djava.util.concurrent.ForkJoinPool.common.parallelism=N` is set. In a container the processor count comes from the CPU limit, so `limits.cpu: 2` gives 2 processors and a parallelism of 1. The "minus one" exists because the thread that starts a parallel stream also works on it; the design assumes callers participate and tasks never wait.

```
JDK 25, 2-CPU pod

request threads --------------- supplyAsync(remoteCall) ------+
parallelStream() tasks (forked) ------------------------------+--> common pool submission queue (unbounded)
cache library: refresh tasks ---------------------------------+              |
                                                                             v
                                                       [ commonPool-worker-1 ]   <- the only worker
                                                         blocked in socket read, 10 s per call
```

**The arithmetic.** One worker, 10 seconds per blocked task: the pool completes 0.1 tasks per second. If the service submits 50 asynchronous tasks per second, the backlog grows by about 50 per second; after one minute roughly 3,000 tasks are queued, and a cache refresh submitted now is behind 3,000 x 10 s of work. The queue is unbounded, so the next symptom is heap growth. Nothing is rejected and nothing is logged.

**The parallel stream.** `list.parallelStream().map(this::lookup)` splits the work into tasks; the calling thread executes some and forks the rest to the common pool. With one worker the stream runs on two threads at most. If `lookup` blocks, the caller and the worker are both stuck in I/O, and the worker is unavailable to every other user of the pool for the duration.

**JDK 24 and earlier at parallelism 1.** `CompletableFuture` checked whether common-pool parallelism was greater than 1 and, if not, used an internal executor that starts a new thread for every async task. On the 2-CPU pod the slow dependency then produces `rate x 10 s` live threads (50/s gives 500 threads, each with its own stack) rather than a queue — a different symptom, memory and thread exhaustion (J16), from the same root cause. JDK 25 removed that fallback: the default async executor is always the common pool (a configured parallelism of zero is raised to two). A service that "worked" on JDK 21 by silently creating threads can therefore stall after the upgrade to 25 with no code change — a runtime behaviour change tests will not catch (J40).

**Why blocking is not compensated.** A `ForkJoinPool` adds spare threads only when a worker blocks in ways it knows about: joining another fork-join task, or through `ManagedBlocker`. A socket read inside a JDBC driver or HTTP client is invisible to it (J29, follow-up 3).

### Diagnosis

1. **What the JVM thinks it has.**

```bash
java -XshowSettings:system -version 2>&1 | grep -i -A3 'cpu'     # container CPU detection (Linux)
jcmd <pid> VM.system_properties | grep ForkJoinPool               # any explicit overrides
```

and log `Runtime.getRuntime().availableProcessors()` and `ForkJoinPool.getCommonPoolParallelism()` at startup.

2. **Thread dump.**

```bash
jcmd <pid> Thread.print | grep -A14 'ForkJoinPool.commonPool-worker'
```

Hypothesis confirmed when the single `ForkJoinPool.commonPool-worker-1` thread is `RUNNABLE` in a socket read (or `WAITING` on a lock or `TIMED_WAITING` in sleep) with application frames from the remote client. On JDK 24 or earlier at parallelism 1, look instead for hundreds of unnamed `Thread-N` threads with `CompletableFuture$AsyncSupply.run` at the bottom of the stack.

3. **Pool state.** `ForkJoinPool.commonPool().toString()` prints a line similar to:

```
ForkJoinPool[Running, parallelism = 1, size = 1, active = 1, running = 0, steals = 412, tasks = 0, submissions = 3187]
```

`running = 0` with `active = 1` means the only worker is blocked; a large and growing `submissions` is the backlog. Export `getQueuedSubmissionCount()`, `getActiveThreadCount()` and `getRunningThreadCount()` as gauges.

4. **Find every user of the pool.** In the dump and in JFR, group stacks whose thread name starts with `ForkJoinPool.commonPool-worker`: the frames above `ForkJoinWorkerThread.run` name the stream pipelines, `AsyncSupply` lambdas and library tasks that share it.
5. **Correlate** dependency latency (10 s) with the time-to-start of asynchronous tasks; if they move together, the pool is the coupling.

### Fix

**Immediate mitigation:** pass an explicit executor to the calls that block, and put a timeout on the remote call far below 10 s. That one change takes the slow dependency off the shared pool.

```java
CompletableFuture.supplyAsync(() -> inventoryClient.fetch(id), inventoryExecutor)
                 .orTimeout(800, TimeUnit.MILLISECONDS);
```

Do not "fix" it with `-Djava.util.concurrent.ForkJoinPool.common.parallelism=64`: that turns a CPU pool into an unbounded-queue I/O pool shared by everything, hides the problem until the dependency is slow enough again, and oversubscribes 2 CPUs when the work is computational.

**Durable fix: an executor taxonomy, declared once and injected by name.**

```java
public final class AppExecutors {

    /** CPU-bound work: as many threads as processors, small bounded queue, reject when full. */
    public static ThreadPoolExecutor cpu() {
        int n = Runtime.getRuntime().availableProcessors();
        return new ThreadPoolExecutor(n, n, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(n * 4),
                Thread.ofPlatform().name("cpu-", 0).daemon(true).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    /** Blocking I/O: one virtual thread per task (JDK 21+); concurrency is limited per dependency, not here. */
    public static ExecutorService io() {
        return Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("io-", 0).factory());
    }
}

/** One per downstream dependency: the bulkhead that the thread pool used to provide implicitly (J02). */
public final class DependencyLimit {
    private final Semaphore permits;
    private final Duration maxWait;

    public DependencyLimit(int maxConcurrent, Duration maxWait) {
        this.permits = new Semaphore(maxConcurrent);
        this.maxWait = maxWait;
    }

    public <T> T call(Callable<T> remoteCall) throws Exception {
        if (!permits.tryAcquire(maxWait.toMillis(), TimeUnit.MILLISECONDS))
            throw new RejectedExecutionException("dependency saturated");   // shed load, do not queue forever
        try { return remoteCall.call(); } finally { permits.release(); }
    }
}
```

The batch lookup stops being a parallel stream, because it is I/O:

```java
List<Item> lookupAll(List<String> ids) throws Exception {
    try (ExecutorService io = AppExecutors.io()) {
        List<Future<Item>> futures = new ArrayList<>();
        for (String id : ids)
            futures.add(io.submit(() -> inventoryLimit.call(() -> inventoryClient.fetch(id))));
        List<Item> items = new ArrayList<>();
        for (Future<Item> f : futures) items.add(f.get(1, TimeUnit.SECONDS));
        return items;
    }
}
```

On JDK 17 the I/O executor is a bounded platform `ThreadPoolExecutor` per dependency (size equal to the concurrency limit, short bounded queue, abort policy) instead of virtual threads plus a semaphore. Libraries that default to the common pool are configured explicitly, for example `Caffeine.newBuilder().executor(cacheExecutor)`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Leave defaults | No code | One slow call stalls every async feature; sized by an unrelated CPU limit | Never for services doing I/O |
| Raise common-pool parallelism | Quick relief | Still shared, unbounded queue, no isolation; oversubscribes CPU | Not as a fix; at most a stop-gap during an incident |
| Explicit executor per call site | Isolation where it matters | Discipline at every call; many pools if done ad hoc | Immediate mitigation |
| Taxonomy: CPU pool + per-dependency limits | Isolation, backpressure, observable saturation | Up-front design; sizing each limit | The standard |
| Virtual threads + semaphores | Blocking code, cheap waiting, limits on the real resource | JDK 21+; must add the limits deliberately (J02) | Modern JDKs |
| Bounded platform pool per dependency | Works on older JDKs; natural bulkhead | Thread memory; queue tuning (J31) | JDK 17 and earlier, or libraries that pin |
| Fully non-blocking clients | No threads held in I/O at all | Asynchronous style throughout; event-loop hazards | Very high connection counts (J08) |

### How the fix itself can fail

- **Continuations still land on the wrong thread.** After passing an executor to `supplyAsync`, a later `.thenApply(heavy)` runs on whichever thread completes the stage — possibly an HTTP client's I/O thread. Guardrail: follow-up 3; use `thenApplyAsync(fn, executor)` for anything heavy or blocking.
- **Too many pools.** A pool per team per call site wastes memory and hides total concurrency. Guardrail: a small fixed set owned by the platform, with per-dependency limits as data.
- **Limits sized by guesswork.** A semaphore of 500 on a dependency that handles 50 is no limit. Guardrail: derive from the dependency's capacity and latency, expose in-flight and rejected counts, and review them when dependencies change.
- **Rejections are unhandled.** `RejectedExecutionException` propagates as a 500. Guardrail: map saturation to 429 or 503 with `Retry-After` or to a fallback (J31).
- **A parallel stream sneaks back.** Guardrail: build-time ban (follow-up 5).
- **Timeouts without cancellation.** `orTimeout` completes the future but the blocked call continues to hold its permit until the socket timeout. Guardrail: socket and request timeouts on the client itself, shorter than the caller's deadline (J09).

### Follow-ups

**1.** One. `availableProcessors()` returns 2 from the container's CPU limit, and the common pool uses `max(1, processors − 1)`. With a 1-CPU limit it is also 1. A parallel stream therefore runs on two threads at most (the caller plus the worker). For `CompletableFuture` the consequence is version-dependent: through JDK 24, parallelism 1 made async methods without an executor use a thread-per-task executor instead of the common pool; in JDK 25 they use the common pool, that is, the single worker. Note also that the number follows the limit, not the node: the same image on a 64-core node without a limit gets 63. Capacity that changes by a factor of 63 with a deployment setting is another reason not to depend on it.

**2.** In the JDK: `Collection.parallelStream()` and `stream().parallel()`; `Arrays.parallelSort`, `parallelPrefix` and `parallelSetAll`; `CompletableFuture.supplyAsync`, `runAsync` and every `...Async` method without an executor argument, plus `completeAsync` and the two-argument `delayedExecutor` (and, per the JDK 25 documentation, the delay-based methods such as `orTimeout`); the bulk operations on `ConcurrentHashMap` that take a parallelism threshold (`forEach`, `search`, `reduce`); `SubmissionPublisher` created with its default constructor; and `ForkJoinTask.fork()` or `invoke()` called from a thread that is not in a fork-join pool. Outside the JDK: libraries that default to it, Caffeine being the common example for maintenance and refresh tasks. Not on the common pool: the virtual-thread scheduler (its own fork-join pool), `java.net.http.HttpClient` (its own executor unless one is supplied) and Spring's `@Async` default. The practical rule: any API with an "async" or "parallel" variant and an overload without an executor is using a shared default.

**3.** For the non-async methods (`thenApply`, `thenAccept`, `thenCompose`, `whenComplete`, `handle`), the function runs on the thread that completes the previous stage — or, if that stage is already complete when the method is called, immediately on the calling thread. So the executing thread is decided by a race. This matters because the continuation inherits that thread's constraints: if the stage is completed by an HTTP client's selector or a Netty event loop, a slow or blocking `thenApply` stalls all I/O on that thread; if it runs on the caller, it adds latency to a request thread that thought it had gone asynchronous; if the source ran on the common pool, the continuation consumes common-pool capacity too. `thenApplyAsync(fn)` uses the default executor (the common pool again), and `thenApplyAsync(fn, executor)` is the only form that makes the choice explicit. Guidance: keep non-async continuations trivial (mapping, wrapping); give anything that blocks or computes an explicit executor; do not hop executors for trivial steps, since each hop costs a hand-off.

**4.** Three kinds of work, three execution models. *CPU-bound:* a fixed pool with as many threads as available processors, a small bounded queue and rejection when full; fork-join only for recursive decomposition. *Blocking I/O:* per dependency, a concurrency limit derived from that dependency's capacity, a bounded wait for a permit, and timeouts on the call; executed on a virtual thread per task (JDK 21+) or a bounded platform pool per dependency on older JDKs. A slow dependency then exhausts only its own permits. *Timers and scheduling:* a small scheduler that triggers work but never performs it (J33). Event-loop threads belong to their framework and never block. The common pool is left to the JDK and to CPU-only parallel streams, if those are allowed at all. Everything is created in one place, named, instrumented (active, queued, rejected, time-in-queue) and injected; no call site constructs an executor or relies on a default.

**5.** Make the wrong thing fail early, in three places. *Build:* ban the default-executor overloads and `parallelStream()` with a signature-based checker — for example the forbidden-apis build plugin with entries such as `java.util.concurrent.CompletableFuture#supplyAsync(java.util.function.Supplier)` and `#runAsync(java.lang.Runnable)` — or with ArchUnit, Error Prone or Semgrep rules; verify the exact rule syntax for the tool and version, and allow suppression only with a written justification. *Test and staging:* a blocking detector keyed on thread name. BlockHound can be configured with a predicate that treats `ForkJoinPool.commonPool-worker-*` threads as non-blocking and throws when one blocks (check its compatibility with your JDK); alternatively record JFR during load tests and fail the run if `jdk.SocketRead`, `jdk.ThreadSleep`, `jdk.ThreadPark` or `jdk.JavaMonitorEnter` events above a few milliseconds occur on common-pool threads. *Production:* gauges on common-pool queued submissions and running threads, a periodic canary task measuring time-to-start on the pool, and an alert when it exceeds, say, 100 ms. Underneath all three, provide the paved path — a small shared library with the named executors and limits — so the compliant option is also the easiest one.

### What a weak answer misses

- The size: one worker on a 2-CPU pod, derived from the container limit.
- The version difference: thread-per-task fallback through JDK 24, always the common pool on JDK 25.
- That libraries (cache refresh) share the pool, which is why unrelated features stalled.
- Continuation-thread semantics: passing an executor to `supplyAsync` does not control where `thenApply` runs.
- That raising the parallelism property is not isolation, and that enforcement needs build-time bans plus runtime detection.

Related: J29 (starvation deadlock and fork-join compensation), J31 (queue bounds and rejection), J02 and J07 (limits with virtual threads), J09 (timeouts versus cancellation), J20 (processor count in containers), J26 (cache loading), J33 (scheduled work), J40 (behaviour changes across JDK upgrades).
