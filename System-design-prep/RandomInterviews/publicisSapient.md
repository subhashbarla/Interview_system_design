# Publicis Sapient – Java Backend Interview Q&A (with production-grade code)

Each answer: **short answer -> why -> code you could ship**. Code targets Java 17+/21 and Spring Boot 3.x.

## Table of Contents
**Part A – Round 1**
1. [Longest substring without repeating characters](#1-longest-substring-without-repeating-characters)
2. [Design a Parking Lot (LLD)](#2-design-a-parking-lot-management-system-lld)
3. [Factory pattern](#3-factory-design-pattern)
4. [Abstract Factory pattern](#4-abstract-factory-design-pattern)
5. [Second largest distinct element (Java 8)](#5-second-largest-distinct-element-java-8)
6. [Circuit Breaker pattern](#6-circuit-breaker-pattern)
7. [Docker commands](#7-docker-commands)

**Part B – Core Java / Spring Deep Dives**
8. [Serialization with inheritance](#8-serialization-with-inheritance)
9. [Subclass throwing exceptions the parent doesn't](#9-subclass-throws-exception-when-parent-doesnt)
10. [Comparable vs Comparator](#10-comparable-vs-comparator--how-sorting-works)
11. [Default sorting algorithm and why](#11-which-sorting-algorithm-does-java-use-by-default-and-why)
12. [Spring request workflow & LLD of the application lifecycle](#12-spring-application-workflow-and-lld-for-every-api-request)
13. [Bean lifecycle and how the IoC container manages it](#13-bean-lifecycle-and-how-the-ioc-container-manages-it)
14. [ApplicationContext and custom classes](#14-applicationcontext-and-how-to-use-it-with-custom-classes)
15. [Records vs Lombok](#15-records-vs-lombok)
16. [Design a REST API to list products with N filters](#16-design-a-rest-api-to-list-products-filtered-by-n-criteria)

---

# Part A – Round 1

## 1. Longest substring without repeating characters

**Answer – sliding window + "last seen index" map, O(n) time, O(min(n, alphabet)) space.**
Keep a window `[left, right]` with all-unique characters. When `s[right]` was last seen at index `prev >= left`, jump `left` to `prev + 1` (no need to shrink one-by-one). Track the max window size.

```java
public final class LongestSubstring {

    /** LeetCode 3. Works for any UTF-16 char. */
    public static int lengthOfLongestSubstring(String s) {
        Map<Character, Integer> lastSeen = new HashMap<>();
        int best = 0, left = 0;
        for (int right = 0; right < s.length(); right++) {
            Integer prev = lastSeen.put(s.charAt(right), right);
            if (prev != null && prev >= left) left = prev + 1;   // prev < left => outside window, ignore
            best = Math.max(best, right - left + 1);
        }
        return best;
    }

    /** Faster for ASCII: array instead of HashMap (no boxing). */
    public static int lengthAscii(String s) {
        int[] last = new int[128];
        Arrays.fill(last, -1);
        int best = 0, left = 0;
        for (int r = 0; r < s.length(); r++) {
            char c = s.charAt(r);
            if (last[c] >= left) left = last[c] + 1;
            last[c] = r;
            best = Math.max(best, r - left + 1);
        }
        return best;
    }

    /** Return the substring itself. */
    public static String longest(String s) {
        Map<Character, Integer> last = new HashMap<>();
        int bestLen = 0, bestStart = 0, left = 0;
        for (int r = 0; r < s.length(); r++) {
            Integer prev = last.put(s.charAt(r), r);
            if (prev != null && prev >= left) left = prev + 1;
            if (r - left + 1 > bestLen) { bestLen = r - left + 1; bestStart = left; }
        }
        return s.substring(bestStart, bestStart + bestLen);
    }
}
// "abcabcbb" -> 3 ("abc"), "bbbbb" -> 1, "pwwkew" -> 3 ("wke"), "" -> 0, "abba" -> 2
```
Edge cases to mention: empty string, all same, `"abba"` (why the `prev >= left` check matters), surrogate pairs (use code points if emoji matter). Brute force is O(n^2)/O(n^3) with a Set per substring.

---

## 2. Design a Parking Lot Management System (LLD)

### 2.1 Clarify requirements (say these out loud first)
- **Functional**: multiple floors; vehicle types (bike, car, truck); spot types (small/compact/large); entry gate issues a **ticket** and assigns the nearest suitable free spot; exit gate computes **fee** and frees the spot; pricing differs by vehicle type; "lot full" handling.
- **Non-functional**: thread-safe (many gates in parallel), no double allocation of a spot, extensible (new vehicle types/pricing/allocation rules without touching core), testable (inject `Clock`), O(1) allocation.
- Out of scope unless asked: payment gateway internals, EV charging, reservations, license-plate recognition.

### 2.2 Core entities & design patterns
| Component | Responsibility | Pattern |
|---|---|---|
| `Vehicle` / `VehicleType` | what is parking | value object / enum |
| `ParkingSpot` / `SpotType` | physical slot | entity (state: free/occupied) |
| `ParkingFloor` | owns spots; free-spot pools per type | aggregate |
| `ParkingLot` | facade: `enter()` / `exit()` | Facade / Singleton via DI |
| `Ticket` | proof of entry | immutable record |
| `SpotAllocationStrategy` | which spot to choose (nearest, lowest floor, fill-up) | **Strategy** |
| `FeeStrategy` | pricing (hourly, slabs, flat, weekend) | **Strategy** |
| `PaymentService` | charge at exit | Adapter to gateway |
| `Clock` | time source | injected for testing |

```
EntryGate --> ParkingLot.enter(vehicle) --> AllocationStrategy --> ParkingFloor.free[spotType].poll() --> Ticket
ExitGate  --> ParkingLot.exit(ticketId) --> FeeStrategy.calculate() --> Payment --> Floor.release(spot)
```

### 2.3 Code
```java
// ---------- Domain ----------
public enum VehicleType { BIKE, CAR, TRUCK }

public enum SpotType { SMALL, COMPACT, LARGE }

public record Vehicle(String plate, VehicleType type) {
    public Vehicle { Objects.requireNonNull(plate); Objects.requireNonNull(type); }
}

/** Which spot sizes may host which vehicle, smallest-fitting first (best fit, saves large spots). */
final class Compatibility {
    private static final Map<VehicleType, List<SpotType>> FITS = Map.of(
            VehicleType.BIKE,  List.of(SpotType.SMALL, SpotType.COMPACT, SpotType.LARGE),
            VehicleType.CAR,   List.of(SpotType.COMPACT, SpotType.LARGE),
            VehicleType.TRUCK, List.of(SpotType.LARGE));
    static List<SpotType> spotsFor(VehicleType t) { return FITS.get(t); }
}

public record ParkingSpot(String id, int floor, SpotType type) {}

public record Ticket(String id, Vehicle vehicle, ParkingSpot spot, Instant entryTime) {}

public record Receipt(String ticketId, Duration parked, BigDecimal amount) {}

// ---------- Exceptions ----------
public class LotFullException extends RuntimeException {
    public LotFullException(VehicleType t) { super("No free spot for " + t); }
}
public class InvalidTicketException extends RuntimeException {
    public InvalidTicketException(String id) { super("Unknown or already used ticket " + id); }
}
public class DuplicateEntryException extends RuntimeException {
    public DuplicateEntryException(String plate) { super("Vehicle already inside: " + plate); }
}

// ---------- Floor: O(1) allocate / release, lock-free ----------
public final class ParkingFloor {
    private final int number;
    private final Map<SpotType, Queue<ParkingSpot>> free = new EnumMap<>(SpotType.class);

    public ParkingFloor(int number, Map<SpotType, Integer> capacity) {
        this.number = number;
        capacity.forEach((type, count) -> {
            Queue<ParkingSpot> q = new ConcurrentLinkedQueue<>();
            for (int i = 1; i <= count; i++) q.add(new ParkingSpot("F" + number + "-" + type + "-" + i, number, type));
            free.put(type, q);
        });
    }
    public int number() { return number; }

    /** poll() is atomic => two gates can never receive the same spot. */
    public Optional<ParkingSpot> tryAllocate(SpotType type) {
        Queue<ParkingSpot> q = free.get(type);
        return q == null ? Optional.empty() : Optional.ofNullable(q.poll());
    }
    public void release(ParkingSpot spot) { free.get(spot.type()).offer(spot); }
    public int freeCount(SpotType t) { Queue<ParkingSpot> q = free.get(t); return q == null ? 0 : q.size(); }
}

// ---------- Strategies ----------
public interface SpotAllocationStrategy {
    Optional<ParkingSpot> allocate(List<ParkingFloor> floors, VehicleType type);
}

/** Lowest floor first, smallest fitting spot type first. */
public final class NearestEntranceStrategy implements SpotAllocationStrategy {
    @Override
    public Optional<ParkingSpot> allocate(List<ParkingFloor> floors, VehicleType type) {
        for (SpotType st : Compatibility.spotsFor(type)) {
            for (ParkingFloor f : floors) {
                Optional<ParkingSpot> s = f.tryAllocate(st);
                if (s.isPresent()) return s;
            }
        }
        return Optional.empty();
    }
}

public interface FeeStrategy {
    BigDecimal calculate(Vehicle vehicle, Instant in, Instant out);
}

/** Per-hour rate by vehicle type, partial hours rounded up, first 15 minutes free, daily cap. */
public final class HourlyFeeStrategy implements FeeStrategy {
    private final Map<VehicleType, BigDecimal> hourly;
    private final BigDecimal dailyCap;
    public HourlyFeeStrategy(Map<VehicleType, BigDecimal> hourly, BigDecimal dailyCap) {
        this.hourly = Map.copyOf(hourly); this.dailyCap = dailyCap;
    }
    @Override
    public BigDecimal calculate(Vehicle v, Instant in, Instant out) {
        Duration d = Duration.between(in, out);
        if (d.compareTo(Duration.ofMinutes(15)) <= 0) return BigDecimal.ZERO;
        long hours = (d.toMinutes() + 59) / 60;                       // ceil
        BigDecimal rate = hourly.get(v.type());
        long days = hours / 24, rem = hours % 24;
        BigDecimal remCost = rate.multiply(BigDecimal.valueOf(rem)).min(dailyCap);
        return dailyCap.multiply(BigDecimal.valueOf(days)).add(remCost).setScale(2, RoundingMode.HALF_UP);
    }
}

// ---------- Facade ----------
public final class ParkingLot {
    private final List<ParkingFloor> floors;
    private final SpotAllocationStrategy allocator;
    private final FeeStrategy fees;
    private final Clock clock;

    private final Map<String, Ticket> active = new ConcurrentHashMap<>();   // ticketId -> ticket
    private final Set<String> insidePlates = ConcurrentHashMap.newKeySet(); // blocks duplicate entry

    public ParkingLot(List<ParkingFloor> floors, SpotAllocationStrategy allocator, FeeStrategy fees, Clock clock) {
        this.floors = List.copyOf(floors); this.allocator = allocator; this.fees = fees; this.clock = clock;
    }

    public Ticket enter(Vehicle v) {
        if (!insidePlates.add(v.plate())) throw new DuplicateEntryException(v.plate());
        try {
            ParkingSpot spot = allocator.allocate(floors, v.type()).orElseThrow(() -> new LotFullException(v.type()));
            Ticket t = new Ticket(UUID.randomUUID().toString(), v, spot, clock.instant());
            active.put(t.id(), t);
            return t;
        } catch (RuntimeException e) {
            insidePlates.remove(v.plate());          // roll back the plate reservation
            throw e;
        }
    }

    public Receipt exit(String ticketId) {
        Ticket t = active.remove(ticketId);         // atomic: a ticket can be redeemed once
        if (t == null) throw new InvalidTicketException(ticketId);
        Instant out = clock.instant();
        BigDecimal amount = fees.calculate(t.vehicle(), t.entryTime(), out);
        // In production: charge payment BEFORE releasing; on failure re-insert the ticket (see notes).
        floors.get(t.spot().floor()).release(t.spot());
        insidePlates.remove(t.vehicle().plate());
        return new Receipt(t.id(), Duration.between(t.entryTime(), out), amount);
    }

    public int available(SpotType t) { return floors.stream().mapToInt(f -> f.freeCount(t)).sum(); }
}

// ---------- Wiring + test ----------
public class ParkingLotDemo {
    public static void main(String[] args) {
        var floors = List.of(
                new ParkingFloor(0, Map.of(SpotType.SMALL, 2, SpotType.COMPACT, 3, SpotType.LARGE, 1)),
                new ParkingFloor(1, Map.of(SpotType.COMPACT, 5, SpotType.LARGE, 2)));
        var fees = new HourlyFeeStrategy(Map.of(
                VehicleType.BIKE, new BigDecimal("10"), VehicleType.CAR, new BigDecimal("30"),
                VehicleType.TRUCK, new BigDecimal("60")), new BigDecimal("400"));
        var lot = new ParkingLot(floors, new NearestEntranceStrategy(), fees, Clock.systemUTC());

        Ticket t = lot.enter(new Vehicle("KA01AB1234", VehicleType.CAR));
        Receipt r = lot.exit(t.id());
    }
}
```
**Unit test with a fake clock (why we inject `Clock`):**
```java
@Test void chargesTwoHoursForOneHourFiftyMinutes() {
    var clock = new MutableClock(Instant.parse("2026-01-01T10:00:00Z"));
    var lot = new ParkingLot(List.of(new ParkingFloor(0, Map.of(SpotType.COMPACT, 1))),
            new NearestEntranceStrategy(), new HourlyFeeStrategy(Map.of(VehicleType.CAR, new BigDecimal("30")), new BigDecimal("400")), clock);
    Ticket t = lot.enter(new Vehicle("A1", VehicleType.CAR));
    clock.advance(Duration.ofMinutes(110));
    assertEquals(new BigDecimal("60.00"), lot.exit(t.id()).amount());
}

@Test void neverDoubleAllocatesUnderConcurrency() throws Exception {
    var lot = new ParkingLot(List.of(new ParkingFloor(0, Map.of(SpotType.COMPACT, 50))),
            new NearestEntranceStrategy(), fees, Clock.systemUTC());
    var ids = ConcurrentHashMap.<String>newKeySet();
    var pool = Executors.newFixedThreadPool(16);
    var futures = IntStream.range(0, 200).mapToObj(i -> pool.submit(() -> {
        try { ids.add(lot.enter(new Vehicle("P" + i, VehicleType.CAR)).spot().id()); } catch (LotFullException ignored) {}
    })).toList();
    for (var f : futures) f.get();
    assertEquals(50, ids.size());               // exactly capacity, all distinct
}
```

### 2.4 Extension / production discussion points
- **New vehicle type** (e.g., EV): add enum value + `Compatibility` entry + rate; closed to modification elsewhere (Open/Closed via strategies).
- **Persistence**: tickets in a DB (`ticket` table with unique `(plate) WHERE exit_time IS NULL` partial index); spot state in DB/Redis for multi-instance gates; allocation via `SELECT ... FOR UPDATE SKIP LOCKED` or Redis `LPOP` on per-type free lists.
- **Distributed gates**: one lot service behind an API (`POST /entries`, `POST /exits/{ticketId}`), idempotent exits (ticket redeemed once), idempotency key on payment.
- **Payment failure at exit**: keep ticket active (don't release spot) until payment succeeds; "lost ticket" flow = plate lookup + penalty fee.
- **Display boards**: observer/event (`SpotReleased`, `SpotAllocated`) -> counters.
- **Pricing rules growing**: chain of `FeeRule`s (Decorator/Chain of Responsibility): base + weekend surcharge + loyalty discount.
- Money = `BigDecimal` (never `double`), time = `Instant` + injected `Clock`.

---

## 3. Factory Design Pattern

**Answer.** A *creational* pattern that **centralizes object creation behind a method/class**, so callers depend on an **interface** and don't use `new ConcreteClass()`. The factory decides *which* implementation to instantiate from input (type, config, environment).
Variants: **Simple/Static Factory** (one method with a switch/map), **Factory Method** (abstract creator, subclasses decide the product), (**Abstract Factory** is a separate pattern, Q4).

**Use when**: the concrete type is chosen at runtime (channel, region, file format, provider); creation logic is non-trivial (config, pooling, validation); you want to add implementations without changing callers (Open/Closed); you need to swap implementations in tests.
**Real examples**: JDK `Calendar.getInstance()`, `NumberFormat.getInstance()`, `List.of()`, `Executors.newFixedThreadPool()`, `DocumentBuilderFactory`, Spring `BeanFactory`/`FactoryBean`, notification channels, payment gateway per country, parsers (CSV/JSON/XML), report exporters.

### Example 1 – Simple Factory (enum + switch, compile-time safe)
```java
public interface NotificationSender { void send(String to, String message); }

class EmailSender implements NotificationSender { public void send(String to, String m) { /* SES */ } }
class SmsSender   implements NotificationSender { public void send(String to, String m) { /* Twilio */ } }
class PushSender  implements NotificationSender { public void send(String to, String m) { /* FCM */ } }

public enum Channel { EMAIL, SMS, PUSH }

public final class NotificationFactory {
    private NotificationFactory() {}
    public static NotificationSender create(Channel channel) {
        return switch (channel) {               // exhaustive switch: adding a Channel breaks compile until handled
            case EMAIL -> new EmailSender();
            case SMS   -> new SmsSender();
            case PUSH  -> new PushSender();
        };
    }
}
NotificationFactory.create(Channel.SMS).send("+91...", "OTP 123456");
```

### Example 2 – Spring-idiomatic factory (no switch, open for extension)
Spring injects all implementations into a `Map<String, T>` keyed by bean name; adding a new channel = adding a new `@Component`, **no factory edits**.
```java
public interface PaymentProcessor {
    String type();                                   // "UPI", "CARD", "NETBANKING"
    PaymentResult pay(PaymentRequest req);
}

@Component class UpiProcessor implements PaymentProcessor {
    public String type() { return "UPI"; }
    public PaymentResult pay(PaymentRequest r) { ... }
}
@Component class CardProcessor implements PaymentProcessor {
    public String type() { return "CARD"; }
    public PaymentResult pay(PaymentRequest r) { ... }
}

@Component
public class PaymentProcessorFactory {
    private final Map<String, PaymentProcessor> byType;

    public PaymentProcessorFactory(List<PaymentProcessor> processors) {
        this.byType = processors.stream().collect(Collectors.toUnmodifiableMap(PaymentProcessor::type, Function.identity()));
    }
    public PaymentProcessor forType(String type) {
        PaymentProcessor p = byType.get(type.toUpperCase());
        if (p == null) throw new UnsupportedPaymentTypeException(type);
        return p;
    }
}

@Service @RequiredArgsConstructor
class CheckoutService {
    private final PaymentProcessorFactory factory;
    PaymentResult checkout(PaymentRequest req) { return factory.forType(req.method()).pay(req); }
}
```

### Example 3 – Factory Method (subclass decides)
```java
abstract class ReportExporter {                       // creator
    public final byte[] export(Report r) {            // template method uses the factory method
        Formatter f = createFormatter();
        return f.format(r);
    }
    protected abstract Formatter createFormatter();   // factory method
}
class PdfExporter extends ReportExporter { protected Formatter createFormatter() { return new PdfFormatter(); } }
class CsvExporter extends ReportExporter { protected Formatter createFormatter() { return new CsvFormatter(); } }
```
**Pitfalls**: giant `switch` that grows forever (use registry/Spring map), factory that returns `null` (throw or `Optional`), hiding constructor args needed for testing, overusing the pattern for trivially simple objects.

---

## 4. Abstract Factory Design Pattern

**Answer.** Provides an interface to create **families of related objects** without specifying concrete classes. One factory object produces *several* products that are **guaranteed to be compatible** with each other.

| | Factory (Method) | Abstract Factory |
|---|---|---|
| Creates | **one** product type | a **family** of related products |
| Structure | one method (`create`) | factory interface with **many** `createX()` methods |
| Extension | add new product variant | add new **family** (easy); add a new product *kind* (hard - touches all factories) |
| Typical use | pick a sender/parser | pick a whole cloud/UI-theme/DB-dialect stack |
| Implemented by | method/subclass | composition of factories (often implemented using factory methods) |

### Example – cloud provider family (Storage + Queue + Secrets must all be from the same cloud)
```java
// Products
public interface ObjectStorage { void put(String key, byte[] data); byte[] get(String key); }
public interface MessageQueue  { void publish(String topic, String msg); }

// Abstract factory
public interface CloudFactory {
    ObjectStorage storage();
    MessageQueue queue();
}

// Family 1: AWS
class S3Storage implements ObjectStorage { /* S3Client */ public void put(String k, byte[] d) {} public byte[] get(String k) { return null; } }
class SqsQueue  implements MessageQueue  { public void publish(String t, String m) { /* SQS */ } }
@Configuration @ConditionalOnProperty(name = "cloud.provider", havingValue = "aws")
class AwsFactory implements CloudFactory {
    public ObjectStorage storage() { return new S3Storage(); }
    public MessageQueue queue()    { return new SqsQueue(); }
}

// Family 2: GCP
class GcsStorage implements ObjectStorage { public void put(String k, byte[] d) {} public byte[] get(String k) { return null; } }
class PubSubQueue implements MessageQueue { public void publish(String t, String m) { /* Pub/Sub */ } }
@Configuration @ConditionalOnProperty(name = "cloud.provider", havingValue = "gcp")
class GcpFactory implements CloudFactory {
    public ObjectStorage storage() { return new GcsStorage(); }
    public MessageQueue queue()    { return new PubSubQueue(); }
}

// Client depends only on the abstractions
@Service
class InvoiceArchiver {
    private final ObjectStorage storage; private final MessageQueue queue;
    InvoiceArchiver(CloudFactory cloud) { this.storage = cloud.storage(); this.queue = cloud.queue(); }
    void archive(String id, byte[] pdf) { storage.put("invoices/" + id, pdf); queue.publish("invoice-archived", id); }
}
```
**Plain-Java selection:**
```java
static CloudFactory forProvider(String p) {
    return switch (p) { case "aws" -> new AwsFactory(); case "gcp" -> new GcpFactory(); default -> throw new IllegalArgumentException(p); };
}
```
**JDK/real examples**: `javax.xml.parsers.DocumentBuilderFactory`, JDBC (`Connection` creates `Statement`, `PreparedStatement` for a given driver family), Swing look-and-feel, UI toolkits (Button+Checkbox per theme), DB dialect families (Hibernate dialect-specific SQL generators), cross-region payment stacks.
**Trade-off**: adding a new product to the family means changing the interface and **every** factory.

---

## 5. Second largest distinct element (Java 8)

```java
// Stream version: distinct -> sort desc -> skip(1) -> first.  O(n log n)
public static OptionalInt secondLargest(int[] a) {
    return Arrays.stream(a).boxed()
            .distinct()
            .sorted(Comparator.reverseOrder())
            .skip(1)
            .mapToInt(Integer::intValue)
            .findFirst();
}
// [5, 9, 9, 3, 7] -> 7      [4, 4, 4] -> empty      [] -> empty

// Using a generic helper for Nth largest
static <T extends Comparable<T>> Optional<T> nthLargest(Collection<T> c, int n) {
    return c.stream().distinct().sorted(Comparator.reverseOrder()).skip(n - 1L).findFirst();
}

// Collect to TreeSet: sorted+distinct for free
Optional<Integer> second = Arrays.stream(a).boxed().collect(Collectors.toCollection(TreeSet::new))
        .descendingSet().stream().skip(1).findFirst();

// O(n) single pass, O(1) space (what you'd write for huge arrays) - no streams
public static OptionalInt secondLargestLinear(int[] a) {
    long first = Long.MIN_VALUE, second = Long.MIN_VALUE;       // long avoids Integer.MIN_VALUE ambiguity
    for (int x : a) {
        if (x > first)               { second = first; first = x; }
        else if (x > second && x < first) second = x;            // strictly less => "distinct"
    }
    return second == Long.MIN_VALUE ? OptionalInt.empty() : OptionalInt.of((int) second);
}

// O(n log k) for Kth largest distinct: min-heap of size k
static OptionalInt kthLargestDistinct(int[] a, int k) {
    PriorityQueue<Integer> heap = new PriorityQueue<>();
    Set<Integer> seen = new HashSet<>();
    for (int x : a) {
        if (!seen.add(x)) continue;
        heap.offer(x);
        if (heap.size() > k) heap.poll();
    }
    return heap.size() == k ? OptionalInt.of(heap.peek()) : OptionalInt.empty();
}
```
Mention: duplicates (`distinct`), fewer than 2 distinct values -> empty (don't return a magic number), `Integer.MIN_VALUE` as legit input, negative numbers, parallel streams not worth it here.
Employees version: `employees.stream().map(Employee::salary).distinct().sorted(Comparator.reverseOrder()).skip(1).findFirst()`.

---

## 6. Circuit Breaker pattern

**Answer.** Wraps remote calls and **fails fast** when the dependency is unhealthy, to stop cascading failures, thread/connection exhaustion and retry storms - and gives the dependency time to recover. Named after an electrical breaker.

### States
```
          failure rate >= threshold (or slow-call rate)
  CLOSED ------------------------------------------------> OPEN
    ^  (calls flow, outcomes recorded in sliding window)    |  (all calls rejected immediately:
    |                                                       |   CallNotPermittedException -> fallback)
    | probe calls succeed                    wait duration elapses
    |                                                       v
    +------------------------- HALF_OPEN <-----------------+
         probe calls fail -> back to OPEN   (allows N trial calls)
```
- **CLOSED**: normal; track success/failure/slow calls in a count- or time-based sliding window.
- **OPEN**: short-circuit every call (microseconds) for `waitDurationInOpenState`; return fallback.
- **HALF_OPEN**: allow a few trial calls; if success rate is good -> CLOSED, else OPEN again.
- (Also `DISABLED` / `FORCED_OPEN` for ops control.)

**When to use**: any synchronous call across a network boundary (HTTP/gRPC/DB/cache) to a dependency that can be slow or down; combine with **timeouts** (breaker without timeout can't see slowness), **retry** (inside the breaker, with backoff+jitter), **bulkhead**, **fallback**. **When NOT**: in-process calls, non-idempotent operations where fallback would corrupt state, or when failure is by 4xx business errors (ignore those exceptions).

### Resilience4j (production)
```yaml
resilience4j:
  circuitbreaker:
    instances:
      inventory:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 50
        minimum-number-of-calls: 20          # don't judge on 2 samples
        failure-rate-threshold: 50
        slow-call-duration-threshold: 2s
        slow-call-rate-threshold: 80
        wait-duration-in-open-state: 30s
        permitted-number-of-calls-in-half-open-state: 5
        automatic-transition-from-open-to-half-open-enabled: true
        record-exceptions: [java.io.IOException, java.util.concurrent.TimeoutException, org.springframework.web.client.HttpServerErrorException]
        ignore-exceptions: [com.acme.BusinessRuleException]
```
```java
@Service
@Slf4j
class InventoryClient {
    private final RestClient rest;
    InventoryClient(RestClient.Builder b) {
        this.rest = b.baseUrl("http://inventory").requestFactory(timeouts(Duration.ofMillis(500), Duration.ofSeconds(2))).build();
    }

    @CircuitBreaker(name = "inventory", fallbackMethod = "stockFallback")
    public Stock stock(String sku) {
        return rest.get().uri("/stock/{sku}", sku).retrieve().body(Stock.class);
    }

    Stock stockFallback(String sku, CallNotPermittedException e) {            // breaker open
        log.warn("Breaker OPEN for inventory; serving cached stock for {}", sku);
        return stockCache.getIfPresent(sku) != null ? stockCache.getIfPresent(sku) : Stock.unknown(sku);
    }
    Stock stockFallback(String sku, Throwable t) {                              // any other failure
        return Stock.unknown(sku);
    }
}

@Bean
RegistryEventConsumer<CircuitBreaker> cbLogging() {
    return new RegistryEventConsumer<>() {
        public void onEntryAddedEvent(EntryAddedEvent<CircuitBreaker> e) {
            e.getAddedEntry().getEventPublisher().onStateTransition(ev ->
                    log.warn("CB {} {} -> {}", ev.getCircuitBreakerName(), ev.getStateTransition().getFromState(), ev.getStateTransition().getToState()));
        }
        public void onEntryRemovedEvent(EntryRemovedEvent<CircuitBreaker> e) {}
        public void onEntryReplacedEvent(EntryReplacedEvent<CircuitBreaker> e) {}
    };
}
```
Metrics: `resilience4j_circuitbreaker_state`, `..._calls_seconds_count{kind=failed|not_permitted}`; alert on `OPEN`.

### Minimal hand-rolled version (whiteboard-friendly)
```java
public final class SimpleCircuitBreaker {
    enum State { CLOSED, OPEN, HALF_OPEN }
    private final int failureThreshold; private final Duration openFor;
    private volatile State state = State.CLOSED;
    private final AtomicInteger failures = new AtomicInteger();
    private volatile Instant openedAt = Instant.MIN;

    public SimpleCircuitBreaker(int failureThreshold, Duration openFor) { this.failureThreshold = failureThreshold; this.openFor = openFor; }

    public <T> T call(Supplier<T> action, Supplier<T> fallback) {
        if (state == State.OPEN) {
            if (Instant.now().isAfter(openedAt.plus(openFor))) state = State.HALF_OPEN;   // let a probe through
            else return fallback.get();
        }
        try {
            T result = action.get();
            failures.set(0); state = State.CLOSED;                                          // success closes
            return result;
        } catch (RuntimeException e) {
            if (state == State.HALF_OPEN || failures.incrementAndGet() >= failureThreshold) {
                state = State.OPEN; openedAt = Instant.now();
            }
            return fallback.get();
        }
    }
}
```
(Real implementations add sliding windows, thread-safety around transitions, limited half-open permits - hence use a library.)

---

## 7. Docker commands

### 7.1 Images
```bash
docker build -t orders-svc:1.4.0 .                      # build from ./Dockerfile
docker build -f Dockerfile.prod --build-arg JAR=app.jar -t orders-svc:prod .
docker buildx build --platform linux/amd64,linux/arm64 -t reg.io/orders:1.4.0 --push .
docker images                                            # list (docker image ls)
docker pull eclipse-temurin:21-jre
docker tag orders-svc:1.4.0 reg.io/team/orders-svc:1.4.0
docker push reg.io/team/orders-svc:1.4.0
docker rmi orders-svc:1.4.0                              # remove image
docker image prune -a                                    # remove unused images
docker history orders-svc:1.4.0                          # layers & sizes
docker save -o orders.tar orders-svc:1.4.0 ; docker load -i orders.tar
docker login reg.io ; docker logout
```
### 7.2 Containers
```bash
docker run -d --name orders -p 8080:8080 -e SPRING_PROFILES_ACTIVE=prod \
   -v /data/orders:/var/lib/orders --network app-net --memory 512m --cpus 1.0 \
   --restart unless-stopped orders-svc:1.4.0
docker run --rm -it ubuntu bash                          # throw-away interactive
docker ps                    docker ps -a                # running / all
docker stop orders           docker start orders         docker restart orders
docker kill orders           docker rm orders            docker rm -f $(docker ps -aq)
docker exec -it orders sh                                # shell into running container
docker cp orders:/app/log.txt ./log.txt                  # copy files
docker inspect orders                                    # full JSON config/state
docker stats                                             # live CPU/mem
docker top orders                                        # processes
docker container prune                                   # remove stopped containers
docker update --memory 1g orders
```
### 7.3 Logs / debugging
```bash
docker logs orders                  docker logs -f --tail 200 orders
docker logs --since 10m --timestamps orders
docker events                       docker diff orders                 # fs changes
docker inspect -f '{{.State.ExitCode}} {{.State.OOMKilled}}' orders    # why did it die?
```
### 7.4 Networking
```bash
docker network ls
docker network create app-net                           # user-defined bridge: DNS by container name
docker network connect app-net orders ; docker network disconnect app-net orders
docker network inspect app-net
docker run --network app-net --name db postgres:16      # orders can reach it at host "db"
docker port orders                                      # port mappings
# network drivers: bridge (default), host, none, overlay (swarm), macvlan
```
### 7.5 Volumes / cleanup
```bash
docker volume create pgdata ; docker volume ls ; docker volume inspect pgdata ; docker volume rm pgdata
docker run -v pgdata:/var/lib/postgresql/data postgres:16        # named volume (persists)
docker run -v $(pwd)/conf:/etc/app:ro orders-svc                 # bind mount read-only
docker system df                                                 # disk usage
docker system prune -a --volumes                                 # DANGEROUS: removes everything unused
```
### 7.6 Compose (multi-container deployment)
```bash
docker compose up -d --build         docker compose down -v        docker compose ps
docker compose logs -f orders        docker compose exec orders sh docker compose pull
docker compose -f compose.yml -f compose.prod.yml up -d            # overrides
```
```yaml
# compose.yml
services:
  orders:
    build: .
    image: reg.io/orders:1.4.0
    ports: ["8080:8080"]
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://db:5432/orders
      SPRING_DATASOURCE_PASSWORD_FILE: /run/secrets/db_pw
    secrets: [db_pw]
    depends_on:
      db: { condition: service_healthy }
    healthcheck:
      test: ["CMD", "wget", "-qO-", "http://localhost:8080/actuator/health/liveness"]
      interval: 15s
      retries: 5
    deploy: { resources: { limits: { cpus: "1", memory: 512M } } }
    restart: unless-stopped
  db:
    image: postgres:16
    environment: { POSTGRES_DB: orders, POSTGRES_PASSWORD_FILE: /run/secrets/db_pw }
    volumes: [pgdata:/var/lib/postgresql/data]
    healthcheck: { test: ["CMD-SHELL", "pg_isready -U postgres"], interval: 5s, retries: 10 }
    secrets: [db_pw]
volumes: { pgdata: {} }
secrets: { db_pw: { file: ./secrets/db_pw.txt } }
```
### 7.7 Production Dockerfile for Spring Boot (multi-stage, non-root, layered)
```dockerfile
# ---- build ----
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY pom.xml mvnw ./ ; COPY .mvn .mvn
RUN ./mvnw -q dependency:go-offline                      # cached layer
COPY src src
RUN ./mvnw -q -DskipTests package && java -Djarmode=layertools -jar target/*.jar extract --destination /out

# ---- runtime ----
FROM eclipse-temurin:21-jre
RUN useradd -r -u 1001 app
WORKDIR /app
COPY --from=build /out/dependencies/ ./
COPY --from=build /out/spring-boot-loader/ ./
COPY --from=build /out/snapshot-dependencies/ ./
COPY --from=build /out/application/ ./
USER 1001
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://localhost:8080/actuator/health/liveness || exit 1
ENTRYPOINT ["java","-XX:MaxRAMPercentage=75","-XX:+ExitOnOutOfMemoryError","org.springframework.boot.loader.launch.JarLauncher"]
```
Best practices: small base image, pin versions (never `latest` in prod), `.dockerignore`, non-root user, one process per container, no secrets in image/ENV (use secrets/Vault), put frequently changing layers last, scan images (`docker scout`, Trivy), set memory/CPU limits and JVM container flags.
**CMD vs ENTRYPOINT**: ENTRYPOINT = the executable; CMD = default args (overridable). **COPY vs ADD**: prefer COPY. **Image vs container**: image = immutable template, container = running instance.

---

# Part B – Core Java / Spring Deep Dives

## 8. Serialization with inheritance

**Question: "Serialization with inheritance - how does it work, and what happens downstream in the child class during deserialization?"**

### Rules (memorize these)
1. If the **parent is `Serializable`**, every subclass is automatically serializable. The whole hierarchy's non-transient, non-static fields are written.
2. If the **parent is NOT `Serializable`** but the child is:
   - The **parent's fields are NOT serialized** (not part of the stream).
   - On **deserialization**, Java walks up to the first non-serializable superclass and calls its **no-arg constructor** to initialize the parent portion. The parent's fields therefore get whatever that constructor sets (defaults like `0`/`null`), **not** the values they had at serialization.
   - That no-arg constructor must be **accessible to the subclass** (`public`/`protected`, or package-private in same package). Otherwise: `java.io.InvalidClassException: ... no valid constructor`.
3. On deserialization, **constructors of `Serializable` classes (the child and any serializable ancestors) are NOT called** - object state is restored directly from the stream (via `ObjectInputStream` + reflection/`ReflectionFactory`). Field initializers and instance-init blocks of those classes don't run either.
4. `transient` fields -> default value (`null`/`0`/`false`) after deserialization; `static` fields are never serialized.
5. Order: serialization writes **top-down** (from the first Serializable ancestor to the child); each class in the chain can have its own private `writeObject/readObject`.
6. `serialVersionUID` mismatch -> `InvalidClassException`. Always declare it explicitly.
7. A `Serializable` class with a field of non-Serializable type -> `NotSerializableException` at write time (mark `transient` or make it serializable).
8. A child can **opt out** even though the parent is serializable by throwing `NotSerializableException` from `writeObject`/`readObject` (or `readObjectNoData`).
9. `Externalizable` is different: uses public no-arg constructor + `readExternal`; full control.

### Demo
```java
class Parent {                                   // NOT Serializable
    protected int parentId = 1;
    protected String parentName = "default";
    public Parent() { System.out.println("Parent() no-arg ctor called"); this.parentId = 0; this.parentName = "from-ctor"; }
    public Parent(int id, String name) { this.parentId = id; this.parentName = name; }
}

class Child extends Parent implements Serializable {
    private static final long serialVersionUID = 1L;
    private String childName;
    private transient String password;
    public Child(int id, String pName, String cName, String pw) {
        super(id, pName); this.childName = cName; this.password = pw;
        System.out.println("Child ctor called");
    }
    @Override public String toString() { return parentId + "/" + parentName + "/" + childName + "/" + password; }
}

Child c = new Child(42, "Alice", "Bob", "secret");
byte[] bytes;
try (var bos = new ByteArrayOutputStream(); var oos = new ObjectOutputStream(bos)) { oos.writeObject(c); oos.flush(); bytes = bos.toByteArray(); }
try (var ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
    Child back = (Child) ois.readObject();       // prints "Parent() no-arg ctor called"; NOT "Child ctor called"
    System.out.println(c);                       // 42/Alice/Bob/secret
    System.out.println(back);                    // 0/from-ctor/Bob/null   <- parent state lost, transient null
}
```

### Fix: persist non-serializable parent state yourself
```java
class Child extends Parent implements Serializable {
    private void writeObject(ObjectOutputStream out) throws IOException {
        out.defaultWriteObject();               // child's non-transient fields
        out.writeInt(parentId);                 // manually save parent's state
        out.writeUTF(parentName);
    }
    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        this.parentId = in.readInt();           // restore after Parent() no-arg ctor already ran
        this.parentName = in.readUTF();
    }
}
```
(Simplest alternative: make the parent `Serializable` too.)

### Production-grade concerns
```java
// 1) Singletons/immutability: readResolve preserves invariants
private Object readResolve() { return INSTANCE; }

// 2) Validate invariants after deserialization (stream can be tampered with)
private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
    in.defaultReadObject();
    if (amount == null || amount.signum() < 0) throw new InvalidObjectException("bad amount");
    items = List.copyOf(items);                        // defensive copy
}

// 3) Child must NOT be serializable although parent is
private void writeObject(ObjectOutputStream out) throws IOException { throw new NotSerializableException(getClass().getName()); }
private void readObject(ObjectInputStream in) throws IOException { throw new NotSerializableException(getClass().getName()); }

// 4) Filter incoming streams (deserialization gadget attacks / RCE)
ObjectInputFilter f = ObjectInputFilter.Config.createFilter("com.acme.model.*;java.base/*;!*");
ois.setObjectInputFilter(f);                           // or -Djdk.serialFilter=...
```
**Best practice**: avoid Java native serialization across trust boundaries (security + brittle across versions). Use **JSON (Jackson), Protobuf, Avro**; for caches (Redis) use JSON/Kryo serializers; keep `serialVersionUID`; records can be serialized (deserialized via canonical constructor, so validation in the compact constructor runs) and enums are safe.

---

## 9. Subclass throws exception when parent doesn't

**Short answer.** An overriding method **cannot** throw **new or broader checked exceptions** than the overridden method declares (compile error). It **can**: throw **any unchecked** exception (`RuntimeException`/`Error`), throw **narrower** (subclass) checked exceptions, or throw **none**. Reason: **Liskov Substitution** - callers compile against the parent's contract (`Parent p = new Child(); p.m();`); if the child could throw a checked exception the caller wasn't forced to handle, type safety would break.

```java
class Parent {
    void load() { }                                   // no throws clause
    void read() throws IOException { }
    void parse() throws Exception { }
}
class Child extends Parent {
    @Override void load() throws IllegalStateException { throw new IllegalStateException("x"); }  // OK  unchecked
    // @Override void load() throws IOException { }                                                  // ERROR checked not allowed
    @Override void read() throws FileNotFoundException { }     // OK  narrower than IOException
    // @Override void read() throws Exception { }                                                    // ERROR broader
    @Override void parse() throws SQLException, IOException { } // OK  both are subclasses of Exception
    // (a child may also drop the throws clause entirely: @Override void parse() { })
}

Parent p = new Child();
p.load();     // no catch needed - the compiler checks against Parent's signature,
              // yet an unchecked IllegalStateException can still blow up at runtime
```
**Rules of thumb**
- The check is against the **overridden method's `throws` clause**, i.e. the *static type* at the call site decides what you must catch.
- Same rule for **interface implementations** and abstract methods.
- Unchecked exceptions are unrestricted - that's the escape hatch (Spring wraps checked `SQLException` into unchecked `DataAccessException` for exactly this reason).
- **Constructors are different**: not inherited/overridden. A child constructor may declare any checked exceptions, but it must also declare (or catch) whatever the **implicit/explicit `super(...)` constructor** throws.
```java
class Base { Base() throws IOException { } }
class Derived extends Base {
    Derived() throws IOException { super(); }       // must declare (can't catch around super())
}
class Base2 { Base2() { } }
class Derived2 extends Base2 { Derived2() throws SQLException { } }   // fine: parent ctor throws nothing, child may add
```
- **Static methods** are hidden, not overridden: no such restriction. **Fields** n/a.
- Overriding with a **`throws Exception` on the parent from the start** is the design fix when implementations legitimately need checked failures.

**How to design this properly in production**
```java
// Option A: parent contract declares a domain checked exception (or broad Exception) up front
interface DocumentStore { Document load(String id) throws DocumentStoreException; }

// Option B (preferred in Spring apps): unchecked domain exceptions, translate at the boundary
interface CustomerRepository { Customer find(long id); }          // no throws

class JdbcCustomerRepository implements CustomerRepository {
    public Customer find(long id) {
        try (var c = ds.getConnection(); var ps = c.prepareStatement("select ...")) {
            ...
        } catch (SQLException e) {                                 // checked, can't leak through the interface
            throw new DataAccessResourceFailureException("find customer " + id, e);   // unchecked wrapper, cause kept
        }
    }
}

// Option C: generic "throws" type parameter (lets implementations pick their exception)
interface ThrowingSupplier<T, E extends Exception> { T get() throws E; }
```
Also: `@Override` on a method that tries to broaden `throws` fails at compile time; with try/finally don't swallow the original. Test with `assertThrows`.

---

## 10. Comparable vs Comparator + how sorting works

| | `Comparable<T>` | `Comparator<T>` |
|---|---|---|
| Package | `java.lang` | `java.util` |
| Method | `int compareTo(T other)` | `int compare(T a, T b)` |
| Defined | **inside** the class (one *natural* order) | **outside** (any number of orders) |
| Modify source needed | yes | no (works for third-party/final classes) |
| Used by | `Collections.sort(list)`, `Arrays.sort`, `TreeMap/TreeSet`, `PriorityQueue` default | `list.sort(cmp)`, `sorted(cmp)`, `TreeMap(cmp)`, `PriorityQueue(cmp)` |

**Return contract**: negative => first < second, `0` equal, positive => first > second. Must be **antisymmetric, transitive, consistent** (violations -> `IllegalArgumentException: Comparison method violates its general contract!` from TimSort). Ideally **consistent with equals** (`compare(a,b)==0` <=> `a.equals(b)`), because `TreeSet/TreeMap` use the comparison, not `equals`, to detect duplicates (`BigDecimal("1.0")` vs `("1.00")`: `equals` false, `compareTo` 0 -> TreeSet keeps one, HashSet keeps both).

**How sorting uses them**: `Collections.sort(list)` -> `list.sort(null)` -> `Arrays.sort(T[], Comparator)` -> **TimSort**, which calls `compare`/`compareTo` repeatedly; with `null` comparator it casts elements to `Comparable` (-> `ClassCastException` if the class doesn't implement it). The algorithm is independent of how you compare - the comparator only answers "which one goes first?".

```java
public class Employee implements Comparable<Employee> {
    private final long id; private final String name; private final String dept; private final BigDecimal salary; private final LocalDate joined;
    // ctor/getters omitted

    @Override public int compareTo(Employee o) { return Long.compare(this.id, o.id); }   // natural order = id
    @Override public boolean equals(Object o) { return o instanceof Employee e && e.id == id; }
    @Override public int hashCode() { return Long.hashCode(id); }
}

// External comparators: composable, null-safe, reversible
Comparator<Employee> bySalaryDescThenName =
        Comparator.comparing(Employee::getSalary, Comparator.nullsLast(Comparator.<BigDecimal>naturalOrder())).reversed()
                  .thenComparing(Employee::getName, String.CASE_INSENSITIVE_ORDER);

employees.sort(bySalaryDescThenName);
List<Employee> top5 = employees.stream().sorted(Comparator.comparing(Employee::getSalary).reversed()).limit(5).toList();
Map<String, Optional<Employee>> topByDept = employees.stream()
        .collect(Collectors.groupingBy(Employee::getDept, Collectors.maxBy(Comparator.comparing(Employee::getSalary))));
TreeMap<String, Employee> byName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
PriorityQueue<Job> pq = new PriorityQueue<>(Comparator.comparingInt(Job::priority).thenComparing(Job::createdAt));

// Locale-aware text sorting
Collator col = Collator.getInstance(Locale.FRENCH); names.sort(col);
```
**Classic bugs**
```java
// 1) Overflow with subtraction
(a, b) -> a.age - b.age                        // WRONG for large/negative ints
(a, b) -> Integer.compare(a.age, b.age)        // RIGHT   (or Comparator.comparingInt)

// 2) Double comparison via subtraction/cast -> use Double.compare (handles NaN, -0.0)
// 3) Inconsistent comparator (random / non-transitive / mutating keys while in a TreeMap)
// 4) Sorting Strings by length then "forgetting" tie-breaker -> unstable-looking output; add thenComparing
// 5) Comparing nullable fields without nullsFirst/nullsLast -> NPE
```
**Which to choose**: `Comparable` for the one obvious natural ordering (ids, dates, versions); `Comparator` for everything else (sort by salary today, joined date tomorrow). Many classes offer both: `String implements Comparable` + `String.CASE_INSENSITIVE_ORDER`.

---

## 11. Which sorting algorithm does Java use by default and why?

| API | Algorithm | Properties | Why |
|---|---|---|---|
| `Arrays.sort(int[]/long[]/double[]/char[]...)` primitives | **Dual-Pivot Quicksort** (Yaroslavskiy; Java 14+ further tuned, with heap-sort fallback to guarantee O(n log n) and merging of runs on nearly-sorted data) | avg O(n log n), in-place O(log n) stack, **not stable** | Primitives of equal value are indistinguishable, so stability is irrelevant; quicksort is fastest in practice (cache-friendly, low constant factor, no allocation). |
| `Arrays.sort(Object[])`, `Collections.sort`, `List.sort`, `Stream.sorted` | **TimSort** (hybrid merge sort + binary insertion sort; Python's algorithm) | **stable**, worst O(n log n), **best O(n)** on already-sorted/partially-sorted data (exploits "runs"), extra space up to n/2 | Objects need **stability** (sort by dept then by name by sorting twice); comparisons through `compareTo` are expensive and merge sort does the **fewest comparisons**; real-world data is often partially ordered. Legacy merge sort before Java 7. |
| `Arrays.parallelSort` | Fork-Join parallel merge sort (switches to sequential sort below ~8192 elements) | stable for objects | Large arrays on multicore. |
| `TreeMap`/`TreeSet` | Red-black tree (not a sort pass; order maintained on insert) | O(log n) per op | Sorted structure on the fly. |

**Details worth stating**
- Dual-pivot: choose 2 pivots, partition into 3 regions `< p1`, `p1..p2`, `> p2`; fewer comparisons/cache misses than classic quicksort; small ranges use insertion sort.
- TimSort: scans for natural ascending/descending **runs**, extends short runs to `minrun` (32-64) with binary insertion sort, then merges runs with a stack under invariants to keep merges balanced and uses "galloping mode" when one run keeps winning.
- Stability demo:
```java
record P(String name, int age) {}
List<P> l = new ArrayList<>(List.of(new P("A", 30), new P("B", 25), new P("C", 30), new P("D", 25)));
l.sort(Comparator.comparingInt(P::age));
// stable => [B(25), D(25), A(30), C(30)]  : B stays before D, A before C (original relative order kept)
```
- Why "comparison method violates its general contract" appears only from TimSort: its merge logic detects inconsistencies.
- Sorting **1 billion records** doesn't fit in memory -> **external merge sort** (sort chunks, spill, k-way merge), or sort in the DB (`ORDER BY` with index) / distributed (Spark).
- Non-comparison sorts (counting/radix) are O(n) for bounded integer keys - Java doesn't use them by default (generic, unbounded keys).
- Sorting algorithm complexity cheat-sheet: Bubble/Insertion/Selection O(n^2); Merge/Heap O(n log n) worst; Quick O(n log n) avg / O(n^2) worst; Counting O(n+k).

---

## 12. Spring application workflow and LLD for every API request

### 12.1 Application lifecycle (boot -> serve -> shutdown)
```
JVM start -> SpringApplication.run()
  1. Environment prepared (props, profiles, env vars)
  2. ApplicationContext created
  3. Bean definitions registered (@ComponentScan, @Configuration, auto-config)
  4. BeanFactoryPostProcessors, BeanPostProcessors registered
  5. Singleton beans instantiated + injected + proxied (@Transactional, @Async)
  6. Embedded Tomcat started (port bound)
  7. Runners executed -> ApplicationReadyEvent -> readiness = ACCEPTING_TRAFFIC
  ... serving requests ...
SIGTERM -> readiness = REFUSING_TRAFFIC -> graceful shutdown (drain in-flight) -> @PreDestroy -> context close -> JVM exit
```

### 12.2 Request lifecycle (every API request, same path)
```
Client
  |  HTTPS
  v
[LB / API Gateway / Ingress]   TLS termination, routing, rate limiting, auth (optional)
  v
[Tomcat connector]  accept -> worker thread http-nio-8080-exec-N
  v
[Servlet Filter chain]
     1. CorrelationIdFilter / MDC (traceId)
     2. Security filter chain: JWT validate -> SecurityContext (authN) -> URL authZ
     3. CORS, compression, rate limit, request logging
  v
[DispatcherServlet]
     HandlerMapping -> @RestController method found
     Interceptors.preHandle  (audit, tenant resolution)
     ArgumentResolvers: @PathVariable, @RequestParam, @RequestBody (Jackson) + @Valid (Bean Validation)
  v
[Controller]        thin: map DTO -> command, call service, map result -> response DTO
  v
[Service]           business logic; @Transactional boundary (proxy: begin tx)
  v
[Repository]        Spring Data JPA -> Hibernate -> HikariCP connection -> DB / cache / other services (via client w/ timeout + circuit breaker)
  v                 commit/rollback (proxy); domain events published (after commit)
[Controller returns DTO]
  v
[ReturnValueHandler] Jackson serializes -> HTTP response (status, headers, body)
  v
Interceptors.postHandle/afterCompletion  (metrics, audit)
  v
Filters unwind (log, clear MDC/SecurityContext) -> response sent -> thread returns to pool
Errors at ANY step -> @RestControllerAdvice -> ProblemDetail (RFC 7807) with correct status
```

### 12.3 LLD: layering & package structure
```
com.acme.orders
 ├─ OrdersApplication.java
 ├─ config/        SecurityConfig, WebConfig, JacksonConfig, ResilienceConfig, AsyncConfig
 ├─ web/           OrderController, dto/ (CreateOrderRequest, OrderResponse), OrderMapper, GlobalExceptionHandler
 ├─ service/       OrderService (interface or class), PricingService
 ├─ domain/        Order, OrderLine (entities), OrderStatus, domain events, domain exceptions
 ├─ repository/    OrderRepository (Spring Data), OrderSpecs
 ├─ client/        InventoryClient, PaymentClient (RestClient + resilience4j)
 ├─ messaging/     OrderEventPublisher, listeners
 └─ common/        CorrelationIdFilter, AuditAspect, ApiError
```
Rules: **Controller -> Service -> Repository** (never skip layers, never return entities from controllers); DTOs at the edge, entities inside; transactions in the **service** layer; cross-cutting via filters/AOP/advice.

### 12.4 Code for one complete request (POST /api/v1/orders)
```java
// ---- web layer ----
public record CreateOrderRequest(@NotNull UUID customerId,
                                 @NotEmpty @Size(max = 100) List<@Valid Line> lines,
                                 @Size(max = 200) String note) {
    public record Line(@NotBlank String sku, @Min(1) @Max(1000) int qty) {}
}
public record OrderResponse(UUID id, OrderStatus status, BigDecimal total, Instant createdAt) {}

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Validated
class OrderController {
    private final OrderService service;

    @PostMapping
    @PreAuthorize("hasAuthority('SCOPE_orders.write')")
    ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest req,
                                         @RequestHeader("Idempotency-Key") @NotBlank String key,
                                         @AuthenticationPrincipal Jwt jwt,
                                         UriComponentsBuilder uri) {
        OrderResponse res = service.create(req, key, jwt.getSubject());
        return ResponseEntity.created(uri.path("/api/v1/orders/{id}").build(res.id())).body(res);
    }

    @GetMapping("/{id}")
    OrderResponse get(@PathVariable UUID id, @AuthenticationPrincipal Jwt jwt) { return service.get(id, jwt.getSubject()); }
}

// ---- service layer ----
@Service
@RequiredArgsConstructor
@Slf4j
class OrderService {
    private final OrderRepository orders;
    private final InventoryClient inventory;
    private final ApplicationEventPublisher events;
    private final OrderMapper mapper;

    @Transactional
    public OrderResponse create(CreateOrderRequest req, String idemKey, String userId) {
        return orders.findByIdempotencyKey(idemKey).map(mapper::toResponse).orElseGet(() -> {
            inventory.reserve(req.lines());                                   // remote call w/ timeout + breaker
            Order order = Order.place(req.customerId(), userId, req.lines(), idemKey);
            orders.save(order);
            events.publishEvent(new OrderPlaced(order.getId()));              // handled AFTER_COMMIT
            return mapper.toResponse(order);
        });
    }

    @Transactional(readOnly = true)
    public OrderResponse get(UUID id, String userId) {
        Order o = orders.findById(id).orElseThrow(() -> new ResourceNotFoundException("Order " + id));
        if (!o.getOwnerId().equals(userId)) throw new AccessDeniedException("Not your order");   // object-level authz
        return mapper.toResponse(o);
    }
}

@Component
class OrderEventHandlers {
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void on(OrderPlaced e) { kafka.send("order-placed", e.orderId().toString(), e); }   // never publish before commit
}

// ---- repository ----
interface OrderRepository extends JpaRepository<Order, UUID> {
    Optional<Order> findByIdempotencyKey(String key);
}

// ---- cross-cutting: correlation + access log ----
@Component @Order(Ordered.HIGHEST_PRECEDENCE)
class CorrelationIdFilter extends OncePerRequestFilter {
    @Override protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String id = Optional.ofNullable(req.getHeader("X-Request-Id")).orElseGet(() -> UUID.randomUUID().toString());
        MDC.put("requestId", id); res.setHeader("X-Request-Id", id);
        long t0 = System.nanoTime();
        try { chain.doFilter(req, res); }
        finally {
            log.info("{} {} -> {} {}ms", req.getMethod(), req.getRequestURI(), res.getStatus(), (System.nanoTime() - t0) / 1_000_000);
            MDC.clear();
        }
    }
}

// ---- error handling ----
@RestControllerAdvice
class GlobalExceptionHandler extends ResponseEntityExceptionHandler {
    @ExceptionHandler(ResourceNotFoundException.class)
    ProblemDetail notFound(ResourceNotFoundException e) { return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage()); }
    @ExceptionHandler(OutOfStockException.class)
    ProblemDetail conflict(OutOfStockException e) { return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage()); }
    @ExceptionHandler(AccessDeniedException.class)
    ProblemDetail denied(AccessDeniedException e) { return ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN, "Forbidden"); }
    @ExceptionHandler(Exception.class)
    ProblemDetail fallback(Exception e) { log.error("Unhandled", e); return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error"); }
}
```
**What to say about each request-time concern**: validation at the edge (400), authN (401) / authZ (403, object-level checks), idempotency (POST), transactions (service layer, short), concurrency (optimistic locking), timeouts + circuit breakers on outbound calls, async side-effects after commit (outbox for reliability), observability (traceId in logs, `http.server.requests` metrics, tracing), consistent error contract, pagination for lists.

---

## 13. Bean lifecycle and how the IoC container manages it

**IoC (Inversion of Control)**: you don't create/wire objects; the **container** does, based on metadata (annotations/Java config/XML), and injects dependencies (**DI**). `BeanFactory` (basic: lazy, `getBean`) -> `ApplicationContext` (adds events, i18n, resources, eager singletons, auto post-processor registration).

### Container internals
- Metadata -> `BeanDefinition` (class, scope, lazy?, depends-on, init/destroy, constructor args) stored in `BeanDefinitionRegistry` (`DefaultListableBeanFactory`).
- Singleton instances cached in `singletonObjects`; **three-level cache** (`singletonObjects` / `earlySingletonObjects` / `singletonFactories`) enables setter-injection circular references (disabled by default in Boot 2.6+).
- `FactoryBean<T>` customizes creation; `BeanPostProcessor`s wrap/modify beans; `BeanFactoryPostProcessor`s modify definitions.

### Lifecycle (singleton)
```
1  Load/parse BeanDefinitions (scan, @Bean, imports)
2  BeanFactoryPostProcessor (e.g. PropertySourcesPlaceholderConfigurer resolves ${...}, ConfigurationClassPostProcessor)
3  Instantiate (constructor injection resolves dependencies first)
4  Populate properties (@Autowired/@Value field & setter)
5  *Aware callbacks: BeanNameAware, BeanFactoryAware, ApplicationContextAware, EnvironmentAware
6  BeanPostProcessor.postProcessBeforeInitialization  -> @PostConstruct runs here
7  InitializingBean.afterPropertiesSet()
8  @Bean(initMethod) custom init
9  BeanPostProcessor.postProcessAfterInitialization    -> AOP proxy (@Transactional/@Async/@Cacheable)
10 READY (stored in the singleton cache; handed to dependants)
-- context.close() / SIGTERM --
11 @PreDestroy  -> DisposableBean.destroy() -> @Bean(destroyMethod)
```
**Scopes**: `singleton` (default, one per container), `prototype` (new each injection; container does **not** manage destroy), `request`, `session`, `application`, `websocket`, custom. Singleton holding prototype: inject `ObjectProvider<Proto>`/`@Lookup`/scoped proxy.
**Lazy**: `@Lazy` / `spring.main.lazy-initialization=true`. **Ordering**: `@DependsOn`, `@Order`.

```java
@Component
class LifecycleDemo implements BeanNameAware, ApplicationContextAware, InitializingBean, DisposableBean {
    private final Dependency dep;
    LifecycleDemo(Dependency dep) { this.dep = dep; log.info("1 constructor"); }
    @Value("${demo.name:x}") void setName(String n) { log.info("2 populate {}", n); }
    @Override public void setBeanName(String n)  { log.info("3 BeanNameAware {}", n); }
    @Override public void setApplicationContext(ApplicationContext c) { log.info("4 ContextAware"); }
    @PostConstruct void init()                  { log.info("5 @PostConstruct"); }
    @Override public void afterPropertiesSet()  { log.info("6 afterPropertiesSet"); }
    @PreDestroy void cleanup()                  { log.info("7 @PreDestroy"); }
    @Override public void destroy()             { log.info("8 DisposableBean.destroy"); }
}
```

### Practical: custom `BeanPostProcessor` (what frameworks do internally)
```java
@Retention(RUNTIME) @Target(FIELD) public @interface InjectLogger {}

@Component
public class LoggerInjectionPostProcessor implements BeanPostProcessor {
    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) {
        ReflectionUtils.doWithFields(bean.getClass(), field -> {
            ReflectionUtils.makeAccessible(field);
            field.set(bean, LoggerFactory.getLogger(bean.getClass()));
        }, f -> f.isAnnotationPresent(InjectLogger.class) && f.getType() == Logger.class);
        return bean;
    }
}
@Service class ReportService { @InjectLogger private Logger log; }
```
**Interview traps**: `@PostConstruct` runs **before** the AOP proxy exists (so `@Transactional`/`@Async` on that bean don't apply inside it); prototype beans never get `@PreDestroy`; BeanPostProcessor beans should be `static @Bean` methods; avoid heavy work in constructors/`@PostConstruct` (slow startup); constructor injection is preferred (immutable, detects cycles at startup).

---

## 14. ApplicationContext and how to use it with custom classes

**What it is**: the central `interface ApplicationContext extends ListableBeanFactory, HierarchicalBeanFactory, ApplicationEventPublisher, MessageSource, ResourcePatternResolver, EnvironmentCapable`. It is the **container**: creates/wires beans, publishes events, resolves messages (i18n), loads resources (`classpath:`, `file:`, `https:`), exposes `Environment` (properties/profiles).
Implementations: `AnnotationConfigApplicationContext` (plain Java), `AnnotationConfigServletWebServerApplicationContext` (Boot MVC), `ClassPathXmlApplicationContext`, `GenericApplicationContext`, `ReactiveWebServerApplicationContext`, test: `GenericWebApplicationContext` via MockMvc.

### 14.1 Use in a standalone (non-Boot) program
```java
@Configuration @ComponentScan("com.acme")
class AppConfig {}

try (var ctx = new AnnotationConfigApplicationContext(AppConfig.class)) {
    OrderService s = ctx.getBean(OrderService.class);
    String[] names = ctx.getBeanNamesForType(PaymentProcessor.class);
    Map<String, PaymentProcessor> all = ctx.getBeansOfType(PaymentProcessor.class);
}   // close() triggers @PreDestroy
```

### 14.2 Get access from a custom (managed) class - `ApplicationContextAware`
```java
@Component
public class PluginLoader implements ApplicationContextAware {
    private ApplicationContext ctx;
    @Override public void setApplicationContext(ApplicationContext c) { this.ctx = c; }

    public Plugin load(String type) {                       // runtime lookup by name (strategy)
        return ctx.getBean(type + "Plugin", Plugin.class);
    }
    public Prototype newPrototype() { return ctx.getBean(Prototype.class); }   // fresh prototype each time (or use ObjectProvider)
}
```
Prefer **`ObjectProvider<T>`/constructor injection**; `ApplicationContextAware` is for lookups unknown at compile time.

### 14.3 Use from custom classes **not managed by Spring** (legacy code, JPA listeners, `new`-ed objects, Quartz jobs, servlet-spec classes)
```java
@Component
public class SpringContext implements ApplicationContextAware {
    private static ApplicationContext context;
    @Override public void setApplicationContext(ApplicationContext c) { context = c; }
    public static <T> T bean(Class<T> type) { return context.getBean(type); }
}
// In a class created with `new` (e.g. Hibernate EntityListener / legacy code):
AuditService audit = SpringContext.bean(AuditService.class);
```
Trade-off: a static holder is a Service Locator (hidden dependency, hard to test) - use only at framework boundaries. Alternatives: `@Configurable` (AspectJ), `AutowireCapableBeanFactory.autowireBean(obj)` to inject into an object you created:
```java
@Component
class Wirer {
    private final AutowireCapableBeanFactory factory;
    Wirer(AutowireCapableBeanFactory f) { this.factory = f; }
    <T> T wire(T instance) { factory.autowireBean(instance); factory.initializeBean(instance, "adhoc"); return instance; }
}
```

### 14.4 Custom events (decoupling via the context's event bus)
```java
public record UserRegistered(Long userId, String email) {}                 // any object can be an event (Spring 4.2+)

@Service @RequiredArgsConstructor
class RegistrationService {
    private final ApplicationEventPublisher publisher;                      // ApplicationContext implements it
    @Transactional
    public void register(User u) { users.save(u); publisher.publishEvent(new UserRegistered(u.getId(), u.getEmail())); }
}

@Component
class WelcomeEmailListener {
    @Async @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)   // only if the tx committed
    void on(UserRegistered e) { mailer.sendWelcome(e.email()); }
}
@Component
class AnalyticsListener { @EventListener void on(UserRegistered e) { analytics.track("signup", e.userId()); } }
```
Built-in events: `ContextRefreshedEvent`, `ContextStartedEvent`, `ContextClosedEvent`, `ApplicationReadyEvent`.

### 14.5 Programmatic bean registration (dynamic beans)
```java
@Component
class DynamicBeans implements BeanDefinitionRegistryPostProcessor {
    @Override public void postProcessBeanDefinitionRegistry(BeanDefinitionRegistry reg) {
        for (String tenant : List.of("acme", "globex")) {
            reg.registerBeanDefinition("ds-" + tenant,
                BeanDefinitionBuilder.genericBeanDefinition(HikariDataSource.class, () -> buildDs(tenant)).getBeanDefinition());
        }
    }
    @Override public void postProcessBeanFactory(ConfigurableListableBeanFactory f) {}
}
// Spring 7 / Framework 7: BeanRegistrar;  GenericApplicationContext#registerBean(...) for tests/functional style
```

### 14.6 Other uses
```java
ctx.getEnvironment().getProperty("app.mode");            // properties / profiles
ctx.getMessage("greeting", new Object[]{name}, locale);  // i18n MessageSource
Resource r = ctx.getResource("classpath:templates/mail.html");
Resource[] all = ctx.getResources("classpath*:schemas/*.json");
ctx.getParent();                                          // hierarchical contexts (parent: root, child: servlet)
```
Pitfalls: calling `getBean` at runtime everywhere (service locator anti-pattern), requesting a bean before the context is ready, circular access, memory (holding prototype beans).

---

## 15. Records vs Lombok

| Aspect | `record` (Java 16+) | Lombok |
|---|---|---|
| What | language feature: immutable **data carrier** | annotation processor that **generates bytecode** |
| Generates | canonical ctor, accessors (`name()`), `equals/hashCode/toString` | getters/setters, ctors, `equals/hashCode/toString`, builder, logger, `@With`... |
| Mutability | **immutable** (shallow) | any (`@Data` mutable, `@Value` immutable) |
| Inheritance | can implement interfaces; **cannot extend** classes; implicitly `final` | normal classes - full inheritance |
| Builder | none built-in (hand-write or add Lombok/RecordBuilder) | `@Builder`, `@SuperBuilder`, `@Singular` |
| Validation | compact constructor | `@NonNull`, custom constructors |
| JPA entity | **Not suitable** (needs no-arg ctor, mutable, proxies) - but OK for projections/DTOs | `@Getter/@Setter` fine; **avoid `@Data`/`@EqualsAndHashCode` on entities** |
| Tooling | no plugin, IDE/debugger/refactor friendly, readable stack traces | needs plugin + annotation processor; occasional IDE/JDK upgrade breakage; "magic" |
| Jackson | native support (2.12+) | works via getters/setters/`@Jacksonized @Builder` |
| Pattern matching | **record patterns / deconstruction** (Java 21) | no |
| Serialization | special-cased, safer (canonical ctor) | normal |
| Dependency | none | compile-time dependency, controversial in some orgs |

```java
// Record: DTOs, events, value objects, API responses, map keys, config properties
public record Money(BigDecimal amount, String currency) {
    public Money {                                          // compact ctor: validation + normalization
        Objects.requireNonNull(amount); Objects.requireNonNull(currency);
        amount = amount.setScale(2, RoundingMode.HALF_UP);
        if (amount.signum() < 0) throw new IllegalArgumentException("negative");
    }
    public Money plus(Money o) { requireSameCurrency(o); return new Money(amount.add(o.amount), currency); }
    public static Money inr(String v) { return new Money(new BigDecimal(v), "INR"); }
}
public record ProductDto(UUID id, String name, Money price, List<String> tags) {
    public ProductDto { tags = List.copyOf(tags); }         // records are only SHALLOWLY immutable
}
// Java 21 deconstruction:  if (obj instanceof Money(var amt, var cur)) {...}

// Lombok: JPA entities, builders with many optional fields, logging, legacy code
@Entity @Getter @Setter @NoArgsConstructor(access = AccessLevel.PROTECTED)
@ToString(onlyExplicitlyIncluded = true)
public class Product {
    @Id @GeneratedValue private UUID id;
    @ToString.Include private String name;
    @ManyToOne(fetch = FetchType.LAZY) @ToString.Exclude private Category category;   // avoid lazy-load/recursion in toString
    @Override public boolean equals(Object o) { return o instanceof Product p && id != null && id.equals(p.id); }   // id-based
    @Override public int hashCode() { return getClass().hashCode(); }
}

@Value @Builder(toBuilder = true) @Jacksonized
public class SearchCriteria {                                // many optional params -> builder
    String keyword; @Singular List<String> categories; BigDecimal minPrice; BigDecimal maxPrice;
}
@Slf4j class Svc { void f() { log.info("x"); } }
```
**Lombok pitfalls**: `@Data` on entities (equals/hashCode on mutable/lazy fields -> bugs, `toString` triggers lazy loading/StackOverflow), `@Builder` bypasses invariants unless validated, hidden constructors (`@AllArgsConstructor` + field reorder breaks callers), `@SneakyThrows` hides checked exceptions, debugging generated code.
**Record pitfalls**: shallow immutability (mutable `List`/`Date` inside), no setters for JPA/XML binders that need them, cannot add instance fields, can't extend, Spring `@ConfigurationProperties`/`@ModelAttribute` binding works through the canonical constructor.
**Recommendation**: **records for DTOs/events/value objects/config**; **Lombok (minimal: `@Getter/@Setter/@Builder/@Slf4j`) for JPA entities and builder-heavy classes**; many teams use records + MapStruct and drop Lombok except for `@Slf4j`/`@RequiredArgsConstructor`.

---

## 16. Design a REST API to list products filtered by N criteria

### 16.1 Requirements & API contract
- Filter by: text search, category (multi), brand (multi), price range, rating >= x, in-stock, attributes (color/size...), created date, seller; plus **sorting**, **pagination**; scalable to many filters; stable, cacheable, secure.
- **Endpoint**: `GET /api/v1/products` (a collection read -> GET, cacheable, bookmarkable).
```
GET /api/v1/products?q=running+shoes
      &category=footwear&category=sports            (multi-value: repeat param or comma)
      &brand=nike,adidas
      &minPrice=1000&maxPrice=5000
      &minRating=4
      &inStock=true
      &attr.color=black&attr.size=9
      &createdAfter=2026-01-01
      &sort=price,asc&sort=rating,desc
      &page=0&size=20                                 (or &cursor=eyJ... & limit=20)

200 OK
{
  "items":  [ { "id": "...", "name": "...", "brand": "...", "price": {"amount": 2999.00, "currency": "INR"}, "rating": 4.3, "inStock": true, "thumbnail": "..." } ],
  "page":   { "number": 0, "size": 20, "totalElements": 1342, "totalPages": 68 },   // or "nextCursor": "..."
  "facets": { "brand": {"nike": 120, "adidas": 98}, "category": {...}, "price": {"min": 499, "max": 14999} }   // optional (search engine)
}
Errors: 400 invalid filter/sort field/size too big (ProblemDetail), 401/403, 429 rate-limited.
```
**Very complex filters** (nested AND/OR, > ~2KB URL): `POST /api/v1/products/search` with JSON body (not REST-pure but pragmatic; idempotent, document it; can't be cached by default).
**Design choices**: whitelist filterable & sortable fields (no arbitrary column names -> injection/perf), cap `size` (<= 100), default sort for determinism (`id` tiebreaker), validate ranges (`min <= max`), normalize filter order for cache keys, return only needed fields (list DTO vs detail DTO), `ETag/Cache-Control: max-age=30`, rate limit.

### 16.2 Implementation (Spring Boot + JPA Specifications)
```java
// ---- Filter object: bound from query params; record + validation ----
public record ProductFilter(
        @Size(max = 100) String q,
        @Size(max = 20) List<String> category,
        @Size(max = 20) List<String> brand,
        @PositiveOrZero BigDecimal minPrice,
        @PositiveOrZero BigDecimal maxPrice,
        @DecimalMin("0") @DecimalMax("5") Double minRating,
        Boolean inStock,
        LocalDate createdAfter) {

    @AssertTrue(message = "minPrice must be <= maxPrice")
    boolean isPriceRangeValid() { return minPrice == null || maxPrice == null || minPrice.compareTo(maxPrice) <= 0; }
}

// ---- Entity (excerpt) ----
@Entity @Table(name = "product", indexes = {
        @Index(name = "idx_product_category_price", columnList = "category_id, price"),
        @Index(name = "idx_product_brand", columnList = "brand")})
public class Product {
    @Id UUID id; String name; String brand; BigDecimal price; double rating; int stock; Instant createdAt;
    @ManyToOne(fetch = FetchType.LAZY) Category category;
}

// ---- Repository ----
public interface ProductRepository extends JpaRepository<Product, UUID>, JpaSpecificationExecutor<Product> {}

// ---- Specifications: each criterion is optional and composable ----
public final class ProductSpecs {
    private ProductSpecs() {}

    public static Specification<Product> from(ProductFilter f) {
        return Specification.allOf(                                // null-returning specs are ignored (Spring Data 3)
                like(f.q()), in("category", f.category()), in("brand", f.brand()),
                gte("price", f.minPrice()), lte("price", f.maxPrice()),
                gte("rating", f.minRating()),
                f.inStock() == null ? null : (f.inStock() ? (r, q, cb) -> cb.greaterThan(r.get("stock"), 0)
                                                          : (r, q, cb) -> cb.equal(r.get("stock"), 0)),
                f.createdAfter() == null ? null : gte("createdAt", f.createdAfter().atStartOfDay(ZoneOffset.UTC).toInstant()));
    }

    private static Specification<Product> like(String q) {
        if (q == null || q.isBlank()) return null;
        String pattern = "%" + escapeLike(q.toLowerCase()) + "%";
        return (r, cq, cb) -> cb.like(cb.lower(r.get("name")), pattern, '\\');
    }
    private static Specification<Product> in(String field, List<String> values) {
        if (values == null || values.isEmpty()) return null;
        return (r, cq, cb) -> r.get(field).in(values);                 // category could be r.join("category").get("slug")
    }
    private static <T extends Comparable<? super T>> Specification<Product> gte(String f, T v) {
        return v == null ? null : (r, cq, cb) -> cb.greaterThanOrEqualTo(r.get(f), v);
    }
    private static <T extends Comparable<? super T>> Specification<Product> lte(String f, T v) {
        return v == null ? null : (r, cq, cb) -> cb.lessThanOrEqualTo(r.get(f), v);
    }
    private static String escapeLike(String s) { return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_"); }
}

// ---- Sort whitelist + pageable sanitization ----
@Component
class ProductQuerySupport {
    private static final Map<String, String> SORTABLE = Map.of(
            "price", "price", "rating", "rating", "name", "name", "newest", "createdAt");
    private static final int MAX_SIZE = 100;

    Pageable sanitize(int page, int size, List<String> sort) {
        List<Sort.Order> orders = new ArrayList<>();
        for (String s : sort) {
            String[] p = s.split(",");
            String prop = SORTABLE.get(p[0]);
            if (prop == null) throw new InvalidQueryException("Unsupported sort field: " + p[0]);
            orders.add(p.length > 1 && p[1].equalsIgnoreCase("desc") ? Sort.Order.desc(prop) : Sort.Order.asc(prop));
        }
        orders.add(Sort.Order.asc("id"));                           // deterministic tiebreaker => stable pagination
        return PageRequest.of(Math.max(page, 0), Math.min(Math.max(size, 1), MAX_SIZE), Sort.by(orders));
    }
}

// ---- Service ----
@Service @RequiredArgsConstructor
public class ProductQueryService {
    private final ProductRepository repo;
    private final ProductQuerySupport support;

    @Transactional(readOnly = true)
    public PageResponse<ProductListItem> search(ProductFilter f, int page, int size, List<String> sort) {
        Pageable pageable = support.sanitize(page, size, sort.isEmpty() ? List.of("newest,desc") : sort);
        Page<Product> result = repo.findAll(ProductSpecs.from(f), pageable);
        return PageResponse.of(result.map(ProductListItem::from));
    }
}

// ---- DTOs ----
public record ProductListItem(UUID id, String name, String brand, BigDecimal price, double rating, boolean inStock) {
    static ProductListItem from(Product p) { return new ProductListItem(p.id, p.name, p.brand, p.price, p.rating, p.stock > 0); }
}
public record PageResponse<T>(List<T> items, PageMeta page) {
    public record PageMeta(int number, int size, long totalElements, int totalPages) {}
    static <T> PageResponse<T> of(Page<T> p) {
        return new PageResponse<>(p.getContent(), new PageMeta(p.getNumber(), p.getSize(), p.getTotalElements(), p.getTotalPages()));
    }
}

// ---- Controller ----
@RestController @RequestMapping("/api/v1/products") @Validated @RequiredArgsConstructor
class ProductController {
    private final ProductQueryService service;

    @GetMapping
    ResponseEntity<PageResponse<ProductListItem>> list(@Valid ProductFilter filter,           // record bound from query params
                                                       @RequestParam(defaultValue = "0") @Min(0) int page,
                                                       @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size,
                                                       @RequestParam(defaultValue = "") List<String> sort) {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.maxAge(30, TimeUnit.SECONDS).cachePublic())
                .body(service.search(filter, page, size, sort));
    }
}
```
**Test**
```java
@WebMvcTest(ProductController.class)
class ProductControllerTest {
    @Autowired MockMvc mvc; @MockBean ProductQueryService service;
    @Test void rejectsInvalidPriceRange() throws Exception {
        mvc.perform(get("/api/v1/products").param("minPrice", "500").param("maxPrice", "100"))
           .andExpect(status().isBadRequest());
    }
}
```

### 16.3 Performance & scaling (what separates a senior answer)
- **Indexes** matching the common filter combos: composite `(category_id, price)`, `(brand)`, partial `WHERE stock > 0`; for `LIKE '%x%'` use **PostgreSQL `pg_trgm` GIN index** or full-text search - a leading wildcard can't use a B-tree.
- **`count(*)` is the slow part** of offset pages on big tables: return `hasNext` (fetch `size+1`) or an approximate total; use **keyset/cursor pagination** (`WHERE (price, id) > (:p, :id) ORDER BY price, id LIMIT :n`) for deep paging/infinite scroll.
- **Dynamic attributes** (`color`, `size`, ...): EAV tables get slow -> store in **JSONB with GIN index** (`attributes @> '{"color":"black"}'`) or move to a search engine.
- **When filters, text relevance, facets, typo tolerance are needed -> Elasticsearch/OpenSearch** (denormalized product index, `bool` query with `filter` clauses (cacheable) + `must` for text, `terms` aggregations for facets, `search_after` for paging). DB remains the source of truth, synced via CDC/Kafka.
- **Caching**: HTTP `Cache-Control`/`ETag` for public catalog; Redis cache keyed by a **normalized filter hash** (sorted params) with short TTL for hot queries; invalidate on product update events.
- **Projections** (select only list columns) instead of entities to avoid loading lazy graphs/N+1: `interface ProductListView { UUID getId(); String getName(); ... }`.
- **Protection**: cap page size and number of values per filter, query timeout (`jakarta.persistence.query.timeout`), rate limit per client, reject unknown params (400) so typos don't silently return all products.
- **Observability**: log the normalized filter + latency; metrics by endpoint; slow-query log; `EXPLAIN ANALYZE` on top filter combos.

### 16.4 Alternative: generic filter DSL (for N arbitrary criteria)
```
GET /api/v1/products?filter=price:gte:1000,price:lte:5000,brand:in:nike|adidas,inStock:eq:true
```
```java
public record Criterion(String field, Op op, String value) {}
public enum Op { EQ, NE, GT, GTE, LT, LTE, IN, LIKE }

@Component
class FilterParser {
    private static final Map<String, Class<?>> ALLOWED = Map.of(
            "price", BigDecimal.class, "brand", String.class, "rating", Double.class, "inStock", Boolean.class, "name", String.class);

    List<Criterion> parse(String filter) {
        return Arrays.stream(filter.split(","))
                .map(t -> t.split(":", 3))
                .map(p -> {
                    if (p.length != 3 || !ALLOWED.containsKey(p[0])) throw new InvalidQueryException("Bad filter: " + String.join(":", p));
                    return new Criterion(p[0], Op.valueOf(p[1].toUpperCase()), p[2]);
                }).toList();
    }
}
// Convert each Criterion -> Specification via a switch on Op (typed with ALLOWED), then Specification.allOf(...)
```
Mention libraries (RSQL/FIQL, QueryDSL `Predicate` web binding) and the risk: **always whitelist fields/operators** to avoid exposing internal schema and unindexed full-scans.
