# Publicis Sapient – Round 2 Question Bank: Answers (brief explanation + code)

Source: `Prep for java 1.pdf`. Order follows the PDF. Deeper write-ups of many of these topics are in `Java-Backend-Interview-QA.md` and `publicisSapient.md` in this folder.

## Contents
1. [Coding: Spiral matrix](#1-coding--spiral-matrix)
2. [Core Java](#2-core-java)
3. [Java 8 Collectors](#3-java-8-collectors)
4. [Spring / Backend](#4-spring--backend)
5. [Libraries & Tools](#5-libraries--tools)
6. [Data Structures & Algorithms](#6-data-structures--algorithms)
7. [System Design / Architecture](#7-system-design--architecture)
8. [Design Patterns](#8-design-patterns)
9. [Multithreading / Concurrency](#9-multithreading--concurrency)
10. [SQL / Database & JPA](#10-sql--database--jpa)
11. [Locking & Transactions](#11-locking--transactions)
12. [Performance / Profiling](#12-performance--profiling)
13. [Kafka / Messaging](#13-kafka--messaging)
14. [Non-Functional Requirements](#14-non-functional-requirements)
15. [Miscellaneous (profilers, GC flags, GenAI)](#15-miscellaneous)
16. [Problem 1: Spiral Matrix Generation (solution)](#16-problem-1-spiral-matrix-generation)
17. [Problem 2: Group & Count Blog Posts (solution)](#17-problem-2-grouping--counting-java-8-streams)

---

# 1. Coding – Spiral matrix

**What is a spiral matrix?** An N x N grid filled with 1..N² starting at the top-left, going right, then down, then left, then up, and turning inward each time a boundary is hit.

**How to approach filling in spiral order** – shrinking-boundary technique: keep `top, bottom, left, right`. Fill the top row left->right, then `top++`; right column top->bottom, `right--`; bottom row right->left, `bottom--`; left column bottom->top, `left++`; repeat while `top <= bottom && left <= right`. Time O(N²), space O(1) extra (besides the output).

**Why were you returning a list instead of a matrix?** This is the classic mix-up between two different problems:
- **Spiral Matrix I (LeetCode 54)**: *given* a matrix, **read** it in spiral order -> returns a `List<Integer>`.
- **Spiral Matrix II (LeetCode 59)**: *given* N, **generate** an N x N matrix filled 1..N² in spiral order -> returns `int[][]`.
The task here is the second one, so the return type is `int[][]`; the correct answer to "why" is "I misread it as the traversal problem; the requirement is to *write* values into a matrix". Full refactored solution is in [Problem 1](#16-problem-1-spiral-matrix-generation).

---

# 2. Core Java

### 2.1 What is the `Serializable` interface?
A **marker interface** (no methods) saying "this object may be converted to a byte stream (`ObjectOutputStream`) and rebuilt (`ObjectInputStream`)". Used for persisting objects, sending over RMI, session replication, caching (Redis/Hazelcast with Java serialization). `transient` and `static` fields are skipped. Prefer JSON/Protobuf across systems; native serialization is brittle and a security risk (use `ObjectInputFilter`).

### 2.2 What is `serialVersionUID` and why does it matter?
A `long` version stamp of the class (`private static final long serialVersionUID = 1L;`). It is written into the stream and compared with the class's value on deserialization. If you don't declare it, the JVM computes one from class structure (fields, methods, modifiers), so almost any code change alters it.

### 2.3 What if `serialVersionUID` differs?
`ObjectInputStream.readObject()` throws **`java.io.InvalidClassException`** (`local class incompatible: stream classdesc serialVersionUID = X, local class serialVersionUID = Y`). Keep the same UID for **compatible** changes (adding fields: new fields get defaults; removing fields: ignored), and bump it for incompatible changes (changing a field's type, class hierarchy).
```java
public class Customer implements Serializable {
    private static final long serialVersionUID = 1L;
    private String name;
    private transient String password;   // not serialized -> null after deserialization
}
```

### 2.4 `equals()` / `hashCode()` contract
1. **Reflexive, symmetric, transitive, consistent**; `x.equals(null)` is false.
2. **If `a.equals(b)` then `a.hashCode() == b.hashCode()`** (must hold).
3. Equal hash codes do **not** imply equal objects (collisions are fine).
4. Unequal objects *should* ideally have different hash codes (performance).
Break rule 2 and `HashMap/HashSet` misbehave (duplicate keys, lookups fail). Use the same fields in both, and don't use mutable fields as keys.
```java
public final class Money {
    private final BigDecimal amount; private final String currency;
    @Override public boolean equals(Object o) {
        return this == o || (o instanceof Money m && amount.compareTo(m.amount) == 0 && currency.equals(m.currency));
    }
    @Override public int hashCode() { return Objects.hash(amount.stripTrailingZeros(), currency); }  // consistent with equals
}
// Records generate both automatically.
```

### 2.5 Fail-fast vs fail-safe iterators, and when to use each
| | Fail-fast | Fail-safe (weakly consistent) |
|---|---|---|
| Collections | `ArrayList`, `HashMap`, `HashSet`, `LinkedList` | `CopyOnWriteArrayList`, `ConcurrentHashMap`, `ConcurrentLinkedQueue` |
| Structural modification during iteration | throws `ConcurrentModificationException` (via `modCount` check, best-effort) | no exception |
| How | iterates over the live structure | iterates over a **snapshot** (COW) or a weakly consistent view (CHM) |
| Cost | none | extra memory/copy; may not see latest changes |

**Use fail-fast** for single-threaded code (it exposes bugs early; remove with `iterator.remove()` or `removeIf`). **Use fail-safe** when readers iterate while other threads write (listeners list -> `CopyOnWriteArrayList`; shared caches/counters -> `ConcurrentHashMap`).
```java
List<String> l = new ArrayList<>(List.of("a","b","c"));
for (String s : l) if (s.equals("a")) l.remove(s);      // ConcurrentModificationException
l.removeIf(s -> s.equals("a"));                          // correct

List<Listener> listeners = new CopyOnWriteArrayList<>(); // safe to add/remove while notifying
```

### 2.6 What is a functional interface?
An interface with **exactly one abstract method** (SAM); may have default/static methods and Object methods. Annotate with `@FunctionalInterface` so the compiler enforces it. Built-ins: `Function<T,R>`, `Predicate<T>`, `Consumer<T>`, `Supplier<T>`, `BiFunction`, `UnaryOperator`, `Runnable`, `Callable`, `Comparator`.
```java
@FunctionalInterface
interface Validator<T> { boolean validate(T t); default Validator<T> and(Validator<T> o) { return x -> validate(x) && o.validate(x); } }
```

### 2.7 How are lambdas related to functional interfaces?
A lambda is a **concise implementation of a functional interface's single abstract method**; the target type tells the compiler which interface/method it implements. `Runnable r = () -> System.out.println("hi");`. Method references (`String::length`) are shorthand lambdas. Lambdas compile via `invokedynamic` (not anonymous inner classes), capture only **effectively final** variables, and `this` refers to the enclosing class.
```java
Function<Integer, Integer> square = x -> x * x;
Comparator<String> byLen = Comparator.comparingInt(String::length);
```

### 2.8 How do you combine multiple predicates?
`and()`, `or()`, `negate()`, `Predicate.not()`, `Predicate.isEqual()`; or chain `.filter()` calls.
```java
Predicate<Employee> active   = Employee::isActive;
Predicate<Employee> highPaid = e -> e.salary() > 100_000;
Predicate<Employee> inDept   = e -> "ENG".equals(e.dept());

List<Employee> res = employees.stream()
        .filter(active.and(highPaid).and(inDept.negate()))
        .toList();

// Dynamic N predicates
List<Predicate<Employee>> rules = List.of(active, highPaid);
Predicate<Employee> all = rules.stream().reduce(x -> true, Predicate::and);
Predicate<Employee> any = rules.stream().reduce(x -> false, Predicate::or);
```

### 2.9 What is `ThreadLocal`?
Gives **each thread its own copy** of a variable (`ThreadLocal<T>.get()/set()/remove()`), stored in the thread's `ThreadLocalMap`. Uses: per-request context (user, tenant, trace id/MDC), non-thread-safe helpers (old `SimpleDateFormat`), Spring's `TransactionSynchronizationManager`/`SecurityContextHolder`. **Always `remove()` in `finally`** in pooled threads or you leak memory and leak data between requests. With virtual threads prefer `ScopedValue`.
```java
private static final ThreadLocal<String> TENANT = new ThreadLocal<>();
void handle(Request r) { TENANT.set(r.tenant()); try { service.run(); } finally { TENANT.remove(); } }
```

### 2.10 `Callable` and `Future` – used them? Where? (see also §9)
Yes: `Callable<V>` is a task that **returns a value and can throw checked exceptions**; `Future<V>` is the handle to the result (`get()`, `get(timeout)`, `cancel()`, `isDone()`). Use callables when you need a result or exception back from a background task: parallel fan-out to several services, report generation, batch chunk processing, parallel file/DB reads.
```java
ExecutorService pool = Executors.newFixedThreadPool(4);
Callable<Quote> a = () -> priceClientA.quote(id);
Callable<Quote> b = () -> priceClientB.quote(id);
List<Future<Quote>> fs = pool.invokeAll(List.of(a, b), 2, TimeUnit.SECONDS);   // timeout for the whole batch
Quote best = null;
for (Future<Quote> f : fs) if (!f.isCancelled()) best = min(best, f.get());
```

### 2.11 `Future` vs `CompletableFuture`
| | `Future` | `CompletableFuture` |
|---|---|---|
| Getting the result | blocking `get()` / polling `isDone()` | callbacks: `thenApply`, `thenAccept`, `thenCompose` (non-blocking pipelines) |
| Composition | none | chain, combine (`thenCombine`), `allOf`, `anyOf` |
| Exceptions | `ExecutionException` on `get()` | `exceptionally`, `handle`, `whenComplete` |
| Manual completion | no | `complete()`, `completeExceptionally()` |
| Timeouts | `get(timeout)` | `orTimeout`, `completeOnTimeout` (Java 9) |
| Executor | submitted to an executor | `supplyAsync(supplier, executor)` (default = common ForkJoinPool) |

### 2.12 Where would you use callables?
See 2.10: result-producing background work. If you don't need a result use `Runnable`. In Spring, `@Async` methods returning `CompletableFuture`; `ExecutorService.invokeAll/invokeAny`; scheduled jobs returning status (`ScheduledExecutorService.schedule(Callable)`).

---

# 3. Java 8 Collectors

**Have you used Collectors?** Yes: `toList/toSet/toMap`, `groupingBy`, `partitioningBy`, `counting`, `summingInt`, `averagingDouble`, `mapping`, `joining`, `collectingAndThen`, `teeing` (Java 12), `summarizingInt`.

**`groupingBy` example** – group employees by department, with downstream collectors:
```java
Map<String, List<Employee>> byDept = employees.stream().collect(groupingBy(Employee::dept));
Map<String, Long> countByDept     = employees.stream().collect(groupingBy(Employee::dept, counting()));
Map<String, Double> avgSalary     = employees.stream().collect(groupingBy(Employee::dept, averagingDouble(Employee::salary)));
Map<String, List<String>> names   = employees.stream().collect(groupingBy(Employee::dept, mapping(Employee::name, toList())));
Map<String, Optional<Employee>> top = employees.stream().collect(groupingBy(Employee::dept, maxBy(comparingDouble(Employee::salary))));
Map<Boolean, List<Employee>> part = employees.stream().collect(partitioningBy(e -> e.salary() > 100_000));
Map<String, Long> sorted = countByDept   // sorted by count desc, preserve order
        .entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed())
        .collect(toMap(Map.Entry::getKey, Map.Entry::getValue, (a, b) -> a, LinkedHashMap::new));
```
**Count occurrences with streams**
```java
List<String> words = List.of("a","b","a","c","b","a");
Map<String, Long> freq = words.stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
// {a=3, b=2, c=1}
Map<Character, Long> chars = "hello".chars().mapToObj(c -> (char) c).collect(groupingBy(identity(), counting()));
long n = words.stream().filter("a"::equals).count();                       // single value
Map<String,Integer> viaToMap = words.stream().collect(toMap(w -> w, w -> 1, Integer::sum));
```
Gotcha: `toMap` throws `IllegalStateException` on duplicate keys unless you pass a merge function.

---

# 4. Spring / Backend

### 4.1 How do you implement exception handling in Spring? What is a global exception handler?
Layers: (1) local `@ExceptionHandler` methods inside a controller; (2) **global** handler: a class annotated **`@RestControllerAdvice`** (= `@ControllerAdvice` + `@ResponseBody`) with `@ExceptionHandler` methods applying to all controllers; (3) `@ResponseStatus` on exception classes / `ResponseStatusException`; (4) Boot's `/error` fallback (`BasicErrorController`). Benefits: one consistent error contract (RFC 7807 `ProblemDetail`), no try/catch noise in controllers, correct status codes, never leak stack traces.

### 4.2 Example – handling a custom exception
```java
// 1. Custom exceptions
public class ResourceNotFoundException extends RuntimeException {
    public ResourceNotFoundException(String what, Object id) { super(what + " not found: " + id); }
}
public class InsufficientBalanceException extends RuntimeException {
    private final BigDecimal shortBy;
    public InsufficientBalanceException(BigDecimal shortBy) { super("Insufficient balance, short by " + shortBy); this.shortBy = shortBy; }
    public BigDecimal getShortBy() { return shortBy; }
}

// 2. Throw from the service
@Service class AccountService {
    Account find(long id) { return repo.findById(id).orElseThrow(() -> new ResourceNotFoundException("Account", id)); }
}

// 3. Global handler
@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    @ExceptionHandler(ResourceNotFoundException.class)
    ProblemDetail notFound(ResourceNotFoundException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    }

    @ExceptionHandler(InsufficientBalanceException.class)
    ProblemDetail balance(InsufficientBalanceException ex) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, ex.getMessage());
        pd.setProperty("shortBy", ex.getShortBy());
        return pd;
    }

    @Override   // bean validation (@Valid @RequestBody) -> 400 with field errors
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex, HttpHeaders h, HttpStatusCode s, WebRequest r) {
        ProblemDetail pd = ProblemDetail.forStatus(HttpStatus.BAD_REQUEST);
        pd.setProperty("errors", ex.getFieldErrors().stream().collect(Collectors.toMap(FieldError::getField, FieldError::getDefaultMessage, (a, b) -> a)));
        return ResponseEntity.badRequest().body(pd);
    }

    @ExceptionHandler(Exception.class)          // last resort
    ProblemDetail unexpected(Exception ex) {
        log.error("Unhandled exception", ex);
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR, "Unexpected error");
    }
}
```

### 4.3 HTTP status codes
| Code | Meaning | Use |
|---|---|---|
| **200 OK** | success | GET/PUT result |
| 201 Created | resource created (+ `Location` header) | POST |
| 204 No Content | success, no body | DELETE/PUT |
| **400 Bad Request** | malformed/invalid input | validation failure |
| **401 Unauthorized** | not authenticated (missing/invalid token) | |
| 403 Forbidden | authenticated but not allowed | |
| 404 Not Found | resource doesn't exist | |
| 409 Conflict | state conflict (duplicate, version mismatch) | |
| 422 Unprocessable Entity | semantically invalid | business rule failure |
| 429 Too Many Requests | rate limited (+ `Retry-After`) | |
| **500 Internal Server Error** | unexpected server bug | |
| 502/503/504 | bad gateway / unavailable / gateway timeout | dependency down, overload |

### 4.4 301 vs 302
Both are **redirects** (`Location` header). **301 Moved Permanently**: resource has a new permanent URL; browsers/search engines cache it and update links (SEO). **302 Found** (temporary): keep using the original URL (e.g., login redirect, A/B). Method-preserving versions: **308** (permanent) and **307** (temporary) - 301/302 historically let clients turn a POST into a GET.
```java
return ResponseEntity.status(HttpStatus.MOVED_PERMANENTLY).location(URI.create("https://new.example.com/products/1")).build();
```

---

# 5. Libraries & Tools

### 5.1 Lombok – what problem does it solve?
Removes boilerplate (getters/setters, constructors, `equals/hashCode/toString`, builders, loggers) by generating bytecode at compile time via annotations: `@Getter/@Setter`, `@Data`, `@Value`, `@Builder`, `@RequiredArgsConstructor`, `@Slf4j`, `@NonNull`. Caveats: avoid `@Data` on JPA entities (equals/hashCode/toString with lazy fields), IDE plugin needed, hidden code. Records replace much of it for DTOs.
```java
@Service @RequiredArgsConstructor @Slf4j
class OrderService { private final OrderRepository repo; void f() { log.info("hi"); } }
```

### 5.2 What is `ObjectMapper`?
Jackson's central class (`com.fasterxml.jackson.databind.ObjectMapper`) for converting **Java objects <-> JSON** (serialization `writeValueAsString`, deserialization `readValue`), and `readTree` for generic JSON trees. Thread-safe once configured -> create **one** (Spring Boot auto-configures a bean).
```java
ObjectMapper om = new ObjectMapper().registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
String json = om.writeValueAsString(order);
Order o = om.readValue(json, Order.class);
List<Order> list = om.readValue(json, new TypeReference<List<Order>>() {});
JsonNode tree = om.readTree(json);  tree.path("customer").path("id").asLong();
```

### 5.3 Have you used Jackson? Where?
Yes - Spring MVC/WebFlux request/response bodies (`@RequestBody`/`@ResponseBody` via `MappingJackson2HttpMessageConverter`), `RestClient`/`WebClient`/`RestTemplate`, Kafka JSON serializers, Redis cache serializers, config files (YAML via `jackson-dataformat-yaml`), storing JSONB columns, logging structured JSON. Common annotations: `@JsonProperty`, `@JsonIgnore`, `@JsonIgnoreProperties(ignoreUnknown = true)`, `@JsonInclude(NON_NULL)`, `@JsonFormat`, `@JsonCreator`, `@JsonTypeInfo` (polymorphism), custom `JsonSerializer/Deserializer`.

### 5.4 MapStruct vs Jackson
Different jobs: **Jackson** converts between **Java objects and JSON text** at runtime (reflection). **MapStruct** is a compile-time **annotation processor** that generates plain Java code to map **object -> object** (Entity <-> DTO), type-safe, no reflection, very fast, compile errors for unmapped fields.
```java
@Mapper(componentModel = "spring")
public interface OrderMapper {
    @Mapping(source = "customer.name", target = "customerName")
    @Mapping(target = "total", expression = "java(o.getLines().stream().map(Line::amount).reduce(BigDecimal.ZERO, BigDecimal::add))")
    OrderDto toDto(Order o);
    List<OrderDto> toDtos(List<Order> orders);
}
// Flow: JSON --Jackson--> request DTO --MapStruct--> Entity ... Entity --MapStruct--> response DTO --Jackson--> JSON
```

---

# 6. Data Structures & Algorithms

### 6.1 Sorting algorithms you know
| Algorithm | Best | Average | Worst | Space | Stable | Notes |
|---|---|---|---|---|---|---|
| Bubble | O(n) | O(n²) | O(n²) | O(1) | yes | teaching only |
| Selection | O(n²) | O(n²) | O(n²) | O(1) | no | few swaps |
| Insertion | O(n) | O(n²) | O(n²) | O(1) | yes | great for small/nearly sorted |
| Merge | O(n log n) | O(n log n) | O(n log n) | O(n) | yes | predictable; external sorting |
| Quick | O(n log n) | O(n log n) | O(n²) | O(log n) | no | fastest in practice |
| Heap | O(n log n) | O(n log n) | O(n log n) | O(1) | no | in-place, guaranteed |
| Counting/Radix/Bucket | O(n+k) | | | O(n+k) | yes | integer keys, non-comparison |
| TimSort | O(n) | O(n log n) | O(n log n) | O(n) | yes | Java objects |

### 6.2 Did you implement sorting or rely on Java APIs?
In production, **rely on the JDK**: `Arrays.sort` (Dual-Pivot Quicksort for primitives, TimSort for objects), `List.sort`, `stream.sorted`, `Arrays.parallelSort` for huge arrays, or sort in the database (`ORDER BY` + index). Implementing your own is only for learning/interviews, or special cases (external merge sort for data larger than memory, top-K with a heap instead of a full sort). Quick reference implementation:
```java
static void quickSort(int[] a, int lo, int hi) {
    if (lo >= hi) return;
    int pivot = a[lo + (hi - lo) / 2], i = lo, j = hi;
    while (i <= j) {
        while (a[i] < pivot) i++;
        while (a[j] > pivot) j--;
        if (i <= j) { int t = a[i]; a[i] = a[j]; a[j] = t; i++; j--; }
    }
    quickSort(a, lo, j); quickSort(a, i, hi);
}
static int[] mergeSort(int[] a) {
    if (a.length < 2) return a;
    int[] l = mergeSort(Arrays.copyOfRange(a, 0, a.length / 2)), r = mergeSort(Arrays.copyOfRange(a, a.length / 2, a.length));
    int[] out = new int[a.length]; int i = 0, j = 0, k = 0;
    while (i < l.length && j < r.length) out[k++] = l[i] <= r[j] ? l[i++] : r[j++];   // <= keeps it stable
    while (i < l.length) out[k++] = l[i++];
    while (j < r.length) out[k++] = r[j++];
    return out;
}
// Top-K without full sort: PriorityQueue (min-heap of size K) -> O(n log k)
```

---

# 7. System Design / Architecture

### 7.1 Explain your current application architecture (template to answer)
Structure the answer in this order (about 2 minutes): **business context** (what the system does, scale: RPS, users, data size) -> **high-level diagram** (clients -> API gateway -> microservices -> data stores/queues) -> **tech stack** (Java 17/21, Spring Boot, PostgreSQL, Redis, Kafka, Kubernetes, CI/CD, observability) -> **key flows** (e.g., place order: sync REST + async events) -> **cross-cutting** (security/OAuth2-JWT, resilience, config, logging/tracing) -> **non-functional results** (p99 latency, availability, throughput) -> **your role & decisions/trade-offs** -> **what you'd improve**.
```
Client -> CDN/WAF -> API Gateway (auth, rate limit) -> [Order Svc] -> PostgreSQL
                                                    |-> [Inventory Svc] -> PostgreSQL/Redis
                                                    |-> [Payment Svc] -> external PSP
          Kafka topics: order-created, payment-completed, inventory-reserved  (async choreography)
          Observability: Prometheus/Grafana, ELK/Loki, OpenTelemetry/Jaeger
```

### 7.2 How do microservices communicate?
- **Synchronous**: REST/HTTP (`RestClient`, `WebClient`, OpenFeign), gRPC (low latency, protobuf, streaming). Needs timeouts, retries (idempotent), circuit breakers, service discovery/load balancing.
- **Asynchronous**: message brokers - Kafka, RabbitMQ, SQS/SNS, Pub/Sub - events/commands; decouples availability, absorbs spikes; eventual consistency.
- Plus: shared DB (avoid), API gateway/BFF for clients, service mesh (Istio) for mTLS/retries.
```java
@FeignClient(name = "inventory", url = "${clients.inventory.url}")
interface InventoryClient { @GetMapping("/stock/{sku}") Stock stock(@PathVariable String sku); }

kafkaTemplate.send("order-created", order.id().toString(), new OrderCreated(order.id(), order.total()));
```

### 7.3 How do you handle workflow sequencing between services?
Multi-step business transactions across services (order -> payment -> inventory -> shipping) use the **Saga pattern** (no distributed 2PC):
- **Choreography**: each service reacts to events and emits the next one (`OrderCreated -> PaymentCompleted -> InventoryReserved -> OrderConfirmed`). Simple, decoupled; hard to see the whole flow.
- **Orchestration**: a coordinator (saga orchestrator / workflow engine: Camunda, Temporal, Netflix Conductor, Spring State Machine, AWS Step Functions) calls steps in order and runs **compensating transactions** on failure (refund, release stock). Easier to reason about/monitor.
Supporting patterns: **transactional outbox** (atomic DB write + event), idempotent consumers, correlation/saga id, timeouts, state stored per step, DLQ for stuck messages.
```java
// Orchestrator sketch
void placeOrder(Order o) {
    try {
        payment.charge(o);  inventory.reserve(o);  shipping.schedule(o);  orders.confirm(o);
    } catch (Exception e) {                       // compensate in reverse order
        shipping.cancelQuietly(o); inventory.releaseQuietly(o); payment.refundQuietly(o); orders.reject(o, e.getMessage());
    }
}
```

### 7.4 REST vs async communication?
| | REST (sync) | Async (messaging) |
|---|---|---|
| Coupling | temporal coupling (callee must be up) | decoupled in time |
| Latency | immediate response | eventual |
| Error handling | caller handles (retry/breaker) | retries, DLQ, replay |
| Consistency | easy request/response | eventual consistency, idempotency needed |
| Use for | queries, user-facing reads, need immediate answer | commands/events, long tasks, fan-out, spikes |
Mixed approach: REST/gRPC for reads and "accept" step (return `202 Accepted`), Kafka for downstream processing.

### 7.5 Architecture diagrams – have you created them? Tools?
Yes (answer from your experience). Common approaches: **C4 model** (Context, Container, Component, Code), sequence diagrams for flows, deployment diagrams, ER diagrams. Tools: **draw.io (diagrams.net)**, **Lucidchart**, **Miro/FigJam**, **Excalidraw**, **PlantUML / Mermaid / Structurizr** (diagrams-as-code in Git), **Visio**, **Confluence**, cloud icon sets (AWS/GCP/Azure architecture icons), IntelliJ UML plugin. Mention keeping diagrams versioned with the code (ADR + Mermaid in README).
```mermaid
sequenceDiagram
  Client->>Gateway: POST /orders
  Gateway->>OrderSvc: create
  OrderSvc->>Kafka: OrderCreated
  Kafka->>PaymentSvc: consume
```

---

# 8. Design Patterns

### 8.1 Singleton pattern
Ensure **one instance per JVM/classloader** with a global access point. Use for stateless/shared resources (config, registry, pool, logger). Best implementations: **enum**, **initialization-on-demand holder**, or a Spring singleton bean. Concerns: global state, testing, reflection/serialization/clone can break it.
```java
public enum AppConfig { INSTANCE; public String get(String k) { return System.getProperty(k); } }

public final class Registry {
    private Registry() {}
    private static class Holder { static final Registry I = new Registry(); }   // lazy + thread-safe via class loading
    public static Registry getInstance() { return Holder.I; }
}
```

### 8.2 Double-checked locking
Lazy init with minimal synchronization: check null **without** the lock (fast path), lock, check **again**, create. **`volatile` is mandatory**: `new Singleton()` = allocate -> construct -> assign; without volatile, another thread may see a non-null but partially constructed object due to reordering.
```java
public final class Singleton {
    private static volatile Singleton instance;
    private Singleton() {}
    public static Singleton getInstance() {
        Singleton local = instance;                         // one volatile read on the fast path
        if (local == null) {                                // 1st check (no lock)
            synchronized (Singleton.class) {
                local = instance;
                if (local == null) instance = local = new Singleton();   // 2nd check (locked)
            }
        }
        return local;
    }
}
```

### 8.3 Factory vs Abstract Factory + real-world examples
- **Factory (Method)**: one method returns **one product** of a common interface, choosing the concrete class from input. e.g., `NotificationFactory.create(EMAIL|SMS|PUSH)`, `Calendar.getInstance()`, `Executors.newFixedThreadPool()`, payment processor by method type.
- **Abstract Factory**: an interface for creating a **family of related objects** that must work together; swap the whole family by swapping the factory. e.g., `CloudFactory` -> `AwsFactory{S3, SQS}` / `GcpFactory{GCS, PubSub}`; UI theme (Dark: DarkButton+DarkCheckbox); `DocumentBuilderFactory`; DB dialect families; region-specific tax + invoice + payment stack.
```java
// Factory
interface Sender { void send(String to, String msg); }
class SenderFactory { static Sender of(String ch) { return switch (ch) { case "EMAIL" -> new EmailSender(); case "SMS" -> new SmsSender(); default -> throw new IllegalArgumentException(ch); }; } }

// Abstract Factory
interface CloudFactory { ObjectStorage storage(); MessageQueue queue(); }
class AwsFactory implements CloudFactory { public ObjectStorage storage() { return new S3(); } public MessageQueue queue() { return new Sqs(); } }
class GcpFactory implements CloudFactory { public ObjectStorage storage() { return new Gcs(); } public MessageQueue queue() { return new PubSub(); } }
```
Key difference: Factory = one product; Abstract Factory = factory **of factories/families**, guaranteeing compatible products; adding a new product kind forces edits in all concrete factories.

---

# 9. Multithreading / Concurrency

### 9.1 What are `Callable` and `Future`?
`Callable<V>`: `V call() throws Exception` - a task returning a result/throwing checked exceptions (vs `Runnable.run()` void). `Future<V>`: a placeholder for the pending result - `get()` blocks until done, `get(timeout, unit)`, `isDone()`, `cancel(mayInterrupt)`. Submit with `executor.submit(callable)`.
```java
Future<Integer> f = executor.submit(() -> heavyComputation());
try { int r = f.get(3, TimeUnit.SECONDS); }
catch (TimeoutException e) { f.cancel(true); }
catch (ExecutionException e) { throw new RuntimeException(e.getCause()); }
```

### 9.2 Blocking vs non-blocking
- **Blocking**: the calling thread waits (parked) until the operation finishes: `future.get()`, `InputStream.read()`, JDBC, `BlockingQueue.take()`, `synchronized`. One thread per in-flight operation -> thread count limits throughput.
- **Non-blocking**: the call returns immediately; completion is signaled by callback/future/event; the thread does other work: `CompletableFuture` callbacks, NIO selectors (Netty), Reactor/WebFlux, `AtomicInteger.compareAndSet` (lock-free). Higher throughput per thread, more complex code.
- **Virtual threads (Java 21)** give the scalability of non-blocking with simple blocking-style code for IO-bound work.
- Don't confuse with sync/async: *blocking* is about the thread waiting; *async* is about who gets the result and when.

### 9.3 What is `CompletableFuture`?
A `Future` + `CompletionStage`: composable, **non-blocking async pipelines**. Run tasks on an executor, transform results, combine, and handle errors without calling `get()`.
```java
ExecutorService io = Executors.newFixedThreadPool(16);

CompletableFuture<User>    user   = CompletableFuture.supplyAsync(() -> userClient.get(id), io);
CompletableFuture<Account> acct   = CompletableFuture.supplyAsync(() -> accountClient.get(id), io);

CompletableFuture<Profile> profile = user.thenCombine(acct, Profile::new)            // wait for both
        .thenApply(Profile::sanitize)                                                  // sync transform
        .orTimeout(1, TimeUnit.SECONDS)                                                // Java 9
        .exceptionally(ex -> Profile.fallback(id));                                    // error handling

CompletableFuture<Void> all = CompletableFuture.allOf(f1, f2, f3);                    // fan-out join
user.thenCompose(u -> CompletableFuture.supplyAsync(() -> orders.byUser(u.id()), io)); // dependent async call (flatMap)
```
`thenApply` = map; `thenCompose` = flatMap; `thenCombine` = zip; `*Async` variants run on another thread. Always pass your own executor for blocking work (default is the common ForkJoinPool).

### 9.4 How does double locking work in multithreading?
Same as DCL in 8.2: first check without lock for speed, second check inside `synchronized` for correctness, `volatile` for safe publication. Also applies to lazy init of expensive resources (cache, HTTP client). Alternatives: holder idiom, enum, `AtomicReference.updateAndGet`, `Supplier` memoization, `ConcurrentHashMap.computeIfAbsent`.

---

# 10. SQL / Database & JPA

### 10.1 DDL for Employee and Department tables
```sql
CREATE TABLE department (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        VARCHAR(100) NOT NULL UNIQUE,
    location    VARCHAR(100),
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE employee (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name    VARCHAR(50)  NOT NULL,
    last_name     VARCHAR(50)  NOT NULL,
    email         VARCHAR(150) NOT NULL UNIQUE,
    salary        NUMERIC(12,2) NOT NULL CHECK (salary >= 0),
    hire_date     DATE NOT NULL,
    department_id BIGINT,
    version       BIGINT NOT NULL DEFAULT 0,              -- optimistic locking
    CONSTRAINT fk_employee_department
        FOREIGN KEY (department_id) REFERENCES department(id)
        ON DELETE SET NULL ON UPDATE CASCADE
);
CREATE INDEX idx_employee_department ON employee(department_id);   -- index FK columns (joins, cascades)
```
(MySQL: `BIGINT AUTO_INCREMENT PRIMARY KEY`; Oracle: sequence or identity.)

### 10.2 How to create a foreign key relationship?
A column in the child table references the parent's primary/unique key; the DB enforces **referential integrity**. Either inline in `CREATE TABLE` (above) or later:
```sql
ALTER TABLE employee ADD CONSTRAINT fk_employee_department
    FOREIGN KEY (department_id) REFERENCES department(id);
```
Options: `ON DELETE CASCADE | SET NULL | RESTRICT | NO ACTION`. Always index the FK column.

### 10.3 Relationships in JPA: `@OneToMany` / `@ManyToOne`
One Department has many Employees; each Employee belongs to one Department. The **many side owns the FK** (`@ManyToOne` + `@JoinColumn`); the `@OneToMany(mappedBy=...)` side is the inverse (no extra column).
```java
@Entity @Table(name = "department")
public class Department {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY) private Long id;
    @Column(nullable = false, unique = true) private String name;

    @OneToMany(mappedBy = "department", cascade = CascadeType.ALL, orphanRemoval = true)   // inverse side
    private List<Employee> employees = new ArrayList<>();

    public void addEmployee(Employee e) { employees.add(e); e.setDepartment(this); }       // keep both sides in sync
    public void removeEmployee(Employee e) { employees.remove(e); e.setDepartment(null); }
}

@Entity @Table(name = "employee")
public class Employee {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY) private Long id;
    private String firstName;
    @Version private Long version;

    @ManyToOne(fetch = FetchType.LAZY)                       // LAZY: @ManyToOne is EAGER by default!
    @JoinColumn(name = "department_id", foreignKey = @ForeignKey(name = "fk_employee_department"))
    private Department department;                          // owning side
}
```
Pitfalls: **N+1** when iterating `department.getEmployees()` (use `JOIN FETCH` / `@EntityGraph` / `@BatchSize`), `@OneToMany` defaults to LAZY (good) while `@ManyToOne` defaults to EAGER (set LAZY), forgetting `mappedBy` creates an extra join table, large collections (paginate instead of mapping them), `CascadeType.REMOVE` on big graphs, bidirectional JSON serialization loops (use DTOs).
```java
@Query("select d from Department d left join fetch d.employees where d.id = :id")
Optional<Department> findWithEmployees(@Param("id") Long id);
```

---

# 11. Locking & Transactions

### 11.1 What is optimistic locking?
Assume conflicts are rare: **don't lock rows when reading**; at write time verify nobody changed the row since you read it, using a **version column** (or timestamp). Update succeeds only if the version still matches; otherwise it fails and you retry/return 409.
```java
@Entity class Product { @Id Long id; int stock; @Version long version; }
// SQL issued: UPDATE product SET stock=?, version=version+1 WHERE id=? AND version=?   -> 0 rows => OptimisticLockException

@Retryable(retryFor = OptimisticLockingFailureException.class, maxAttempts = 3, backoff = @Backoff(delay = 50, random = true))
@Transactional
public void decrement(Long id) { Product p = repo.findById(id).orElseThrow(); p.setStock(p.getStock() - 1); }
```

### 11.2 Optimistic vs pessimistic locking
| | Optimistic | Pessimistic |
|---|---|---|
| Idea | detect conflict at commit | prevent conflict by locking up-front |
| Mechanism | `@Version` check on UPDATE | `SELECT ... FOR UPDATE` (`PESSIMISTIC_WRITE`) |
| Blocking | none during read | other transactions wait (or fail with `NOWAIT`/timeout) |
| Best when | low contention, read-heavy, short think-time (web forms) | high contention on the same rows (inventory flash sale, money transfer) |
| Failure mode | retries/conflict errors under contention | waits, **deadlocks**, reduced throughput |
```java
public interface AccountRepo extends JpaRepository<Account, Long> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints(@QueryHint(name = "jakarta.persistence.lock.timeout", value = "3000"))
    @Query("select a from Account a where a.id = :id")
    Optional<Account> lockById(@Param("id") Long id);
}
// Lock rows in a consistent order (by id) to avoid deadlocks.
```
Third option: an **atomic conditional update** `UPDATE stock SET qty = qty - 1 WHERE sku = ? AND qty > 0` (no lock handling in code).

---

# 12. Performance / Profiling

### 12.1 What is a Java profiler?
A tool that observes a running JVM to show **where CPU time, memory allocations, locks and IO go** (method-level hot spots, flame graphs, object histograms, GC behavior, thread states). Low-overhead production-safe: **JFR (Java Flight Recorder) + JDK Mission Control**, **async-profiler**. Others: VisualVM, YourKit, JProfiler, IntelliJ profiler, `jcmd`/`jstack`/`jmap`, Eclipse MAT (heap dump analysis), APM (Datadog, New Relic, Dynatrace, Elastic APM).
```bash
java -XX:StartFlightRecording=duration=120s,filename=rec.jfr,settings=profile -jar app.jar
jcmd <pid> JFR.start duration=60s filename=/tmp/rec.jfr
./asprof -e cpu -d 30 -f flame.html <pid>       # async-profiler flame graph (-e alloc / -e lock too)
```

### 12.2 How do you debug out-of-memory issues?
1. Read the message: `Java heap space`, `Metaspace`, `GC overhead limit exceeded`, `unable to create native thread`, `Direct buffer memory`, container OOMKilled (exit 137 - exceeds cgroup limit, not a Java OOM).
2. Get a **heap dump** at failure: `-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps` (or `jcmd <pid> GC.heap_dump`). Open in **Eclipse MAT** -> *Leak Suspects*, dominator tree, "path to GC roots".
3. Live: `jcmd <pid> GC.class_histogram` twice, compare growth; `jstat -gcutil <pid> 1000`; watch old-gen **after** GC trend (sawtooth that climbs = leak).
4. Typical culprits: unbounded caches/maps, static collections, `ThreadLocal` in pooled threads, listeners not removed, unclosed resources, huge result sets (`findAll`), big in-memory batches, classloader leaks, too many threads, direct buffers.
5. Fix + prevent: bounded caches (Caffeine max size/TTL), streaming/pagination, right-size heap/limits (`-XX:MaxRAMPercentage`), `-XX:+ExitOnOutOfMemoryError` so Kubernetes restarts, alerts on heap/old-gen usage.

### 12.3 How do you monitor application performance?
- **Metrics**: Spring Boot Actuator + Micrometer -> **Prometheus -> Grafana** (RED: rate, errors, duration p50/p95/p99; USE for resources; JVM heap/GC/threads; HikariCP pool; Kafka lag).
- **Logs**: structured JSON + correlation id -> ELK/Loki; **Traces**: OpenTelemetry -> Jaeger/Tempo; **APM**: Datadog/New Relic/Dynatrace.
- **Alerts/SLOs** on latency/error budget, saturation, GC pauses; synthetic checks; load tests (JMeter, Gatling, k6); on-demand JFR/thread dumps.
```yaml
management.endpoints.web.exposure.include: health,metrics,prometheus
management.metrics.distribution.percentiles-histogram.http.server.requests: true
```

### 12.4 GC algorithms
| GC | Flag | Character |
|---|---|---|
| Serial | `-XX:+UseSerialGC` | single-threaded, small heaps/containers |
| Parallel | `-XX:+UseParallelGC` | throughput-oriented, stop-the-world multi-threaded (batch) |
| **G1** (default 9+) | `-XX:+UseG1GC` | region-based, predictable pauses (`MaxGCPauseMillis`), general purpose |
| **ZGC** | `-XX:+UseZGC -XX:+ZGenerational` | concurrent, sub-millisecond pauses, huge heaps |
| Shenandoah | `-XX:+UseShenandoahGC` | concurrent compaction, low pauses |
| CMS | removed (JDK 14) | legacy |
| Epsilon | `-XX:+UseEpsilonGC` | no-op, for testing |
Basics: generational (young: Eden+Survivor -> old), mark-sweep-compact/copy; minor GC (young), mixed/major, **Full GC** (avoid).

### 12.5 How do you reduce GC pressure?
Reduce **allocation rate** and **object lifetime**: avoid creating objects in hot loops/boxing (use primitives, `IntStream`), reuse buffers/`StringBuilder`, avoid `String` concatenation in loops, don't load whole result sets (stream/paginate), use object pools only for heavy objects (connections, buffers), smaller DTOs/projections, cache wisely (bounded), avoid large temporary collections, pre-size collections, avoid finalizers, use primitive collections, compress/limit logging payloads. Tune: right heap size (`-Xms=-Xmx`), young-gen sizing, G1 region size for humongous objects, switch to ZGC if pauses matter. Verify with `-Xlog:gc*` + JFR allocation profiling.

---

# 13. Kafka / Messaging

### 13.1 Have you used Kafka?
Answer with your experience: event streaming between microservices (order/payment events), Spring Kafka (`KafkaTemplate`, `@KafkaListener`), consumer groups, manual offset commits, idempotent consumers, DLQ/retry topics, schema registry (Avro), outbox pattern.
```java
// Producer
kafkaTemplate.send("orders", order.id().toString(), event).whenComplete((r, ex) -> { if (ex != null) log.error("send failed", ex); });
// Consumer
@KafkaListener(topics = "orders", groupId = "billing")
void on(OrderEvent e, Acknowledgment ack) { billing.handle(e); ack.acknowledge(); }
```

### 13.2 What is a Kafka partition?
A topic is split into **partitions**: each an ordered, append-only, immutable log. Partitions provide **parallelism** (each partition consumed by at most one consumer in a group) and **scalability** (spread across brokers). Ordering is guaranteed **only within a partition**. Producer picks the partition: `hash(key) % numPartitions` (same key -> same partition -> per-key ordering) or round-robin/sticky when no key. Each partition has a **leader** and **replicas**. Adding partitions later changes the key->partition mapping.

### 13.3 How does Kafka achieve fault tolerance?
- **Replication**: each partition has `replication.factor` copies (typically 3); one **leader** serves reads/writes, followers replicate; the **ISR** (in-sync replicas) set tracks caught-up followers. Leader failure -> controller elects a new leader from the ISR.
- **Durability knobs**: producer `acks=all` + topic `min.insync.replicas=2` + `enable.idempotence=true`; `unclean.leader.election.enable=false`.
- Multi-AZ rack awareness (`broker.rack`), KRaft/ZooKeeper quorum for metadata, consumer-group rebalancing when a consumer dies, offsets stored in `__consumer_offsets` (replicated), MirrorMaker/cluster linking for DR.

### 13.4 What is a retry mechanism?
Re-attempting a failed operation, since many failures are transient. Done well: **bounded attempts**, **exponential backoff + jitter**, only for retryable errors, idempotent handlers, and an escape hatch (DLQ). In Kafka: *producer* retries (`retries`, `delivery.timeout.ms`, idempotence prevents duplicates); *consumer* retries via Spring Kafka `DefaultErrorHandler` + `ExponentialBackOff`, or **non-blocking retry topics** (`@RetryableTopic`) so a failing message doesn't block the partition.
```java
@RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000, multiplier = 2.0, random = true),
                dltTopicSuffix = ".dlt", include = TransientException.class, exclude = ValidationException.class)
@KafkaListener(topics = "payments")
void consume(PaymentEvent e) { service.process(e); }

@DltHandler void dlt(PaymentEvent e, @Header(KafkaHeaders.EXCEPTION_MESSAGE) String why) { alert.fire(e.id(), why); }
```

### 13.5 What are offsets?
A sequential **number identifying each record's position within a partition**. Consumers track how far they've read: the **committed offset** (stored per consumer group per partition in `__consumer_offsets`) = next record to read after a restart/rebalance. Commit **after** processing (at-least-once) - committing before gives at-most-once; exactly-once needs transactions/idempotence. `auto.offset.reset` (`earliest`/`latest`) decides where a new group starts; you can seek/replay: `consumer.seek(tp, offset)`, `kafka-consumer-groups.sh --reset-offsets`. **Consumer lag** = latest offset - committed offset (key health metric).

### 13.6 What is a Dead Letter Queue (DLQ)?
A separate topic/queue where messages that **cannot be processed after the configured retries** (poison pills, bad schema, persistent business failure) are parked with error metadata (original topic/partition/offset, exception, stack trace) so the main flow keeps moving. Then alert, inspect, fix, and **replay**.
```java
@Bean
DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template,
            (rec, ex) -> new TopicPartition(rec.topic() + ".DLT", rec.partition()));
    var handler = new DefaultErrorHandler(recoverer, new ExponentialBackOffWithMaxRetries(3));
    handler.addNotRetryableExceptions(DeserializationException.class, ValidationException.class);
    return handler;
}
```

---

# 14. Non-Functional Requirements

### 14.1 What NFRs did you handle?
Frame each as **requirement -> technique -> result**.

**Low latency**
- Cache hot data (Caffeine local + Redis), CDN for static content, avoid N+1, indexes, DTO projections, pagination.
- Parallelize independent calls (`CompletableFuture`/virtual threads) with timeouts; connection pooling (Hikari, HTTP keep-alive); async side-effects via Kafka; compression; gRPC internally.
- JVM: right GC (G1/ZGC), warm-up, avoid allocation in hot paths. Measure p95/p99 (not averages).

**High availability**
- No single point of failure: multiple replicas across AZs, load balancer + health checks (K8s readiness/liveness), rolling/blue-green/canary deploys with zero downtime, `PodDisruptionBudget`, autoscaling (HPA).
- DB: primary + replicas with automatic failover, backups/PITR; Kafka replication; Redis Sentinel/Cluster.
- Resilience: timeouts, retries with backoff, circuit breakers, bulkheads, fallbacks, graceful degradation, idempotency; stateless services; multi-region DR (RTO/RPO targets); chaos testing.
- Other NFRs to mention: scalability (horizontal, partitioning), security (OAuth2/JWT, TLS, secrets), observability, maintainability, consistency trade-offs (CAP).

### 14.2 How did you optimize query performance?
1. Find slow queries (slow query log, `pg_stat_statements`, APM) -> `EXPLAIN (ANALYZE, BUFFERS)`.
2. **Indexes**: on WHERE/JOIN/ORDER BY columns; composite (equality first, then range/sort); covering/partial indexes; avoid functions on indexed columns; drop unused indexes.
3. Select only needed columns, **paginate** (keyset over big OFFSETs), avoid `SELECT *`.
4. Fix **N+1** (`JOIN FETCH`/`@EntityGraph`/batch fetching), batch inserts/updates (`jdbc.batch_size`), avoid per-row round trips.
5. Rewrite: `EXISTS` instead of `IN` on big subqueries, avoid `OR`/leading-wildcard `LIKE`, avoid implicit type casts, push filters before joins.
6. Update statistics (`ANALYZE`), partition big tables, archive old data, read replicas, materialized views, cache results.
7. Right-size the connection pool; keep transactions short.

### 14.3 Why avoid `SELECT *`?
- Pulls **unneeded columns** (network, memory, deserialization, GC) - worse for wide rows/BLOB/TEXT.
- Defeats **covering indexes** (index-only scans become table lookups).
- **Fragile**: adding/reordering/dropping columns silently changes results and can break code (positional mapping, `INSERT ... SELECT *`).
- Leaks sensitive columns (PII, password hashes); ambiguous column names in joins.
- Harder optimizer decisions, harder to review.
```sql
SELECT id, name, price FROM product WHERE category_id = :c;     -- explicit
```
```java
interface ProductSummary { Long getId(); String getName(); BigDecimal getPrice(); }   // Spring Data projection => selects only these
List<ProductSummary> findByCategoryId(Long id);
```

---

# 15. Miscellaneous

### 15.1 Have you used Java profiling tools?
See 12.1. Say which you've used (JFR/JMC, VisualVM, async-profiler, YourKit, MAT, IntelliJ profiler) with a concrete story: *"Latency spikes under load -> JFR showed lock contention on a synchronized cache -> replaced with `ConcurrentHashMap`/Caffeine -> p99 dropped from 900 ms to 120 ms."*

### 15.2 Have you worked with GC tuning flags?
Common flags to know:
```bash
-Xms4g -Xmx4g                         # fixed heap (avoid resizing)
-XX:MaxRAMPercentage=75               # container-aware sizing
-XX:+UseG1GC -XX:MaxGCPauseMillis=200 # G1 pause goal
-XX:G1HeapRegionSize=16m              # reduce humongous allocations
-XX:InitiatingHeapOccupancyPercent=35 # start concurrent marking earlier
-XX:+UseZGC -XX:+ZGenerational        # ultra-low pause
-XX:ParallelGCThreads=4 -XX:ConcGCThreads=2
-Xlog:gc*:file=gc.log:time,uptime,level,tags     # unified GC logging (JDK 9+)
-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps -XX:+ExitOnOutOfMemoryError
-XX:MaxMetaspaceSize=256m  -Xss512k
```
Method: **measure first** (GC logs -> GCeasy), change **one** flag at a time, load test, compare pause time/throughput; usually fixing allocation/leaks beats flag tuning.

### 15.3 Google Cloud / Generative AI concepts (RAG, LLM, guardrails)
- **LLM**: large language model (Gemini, GPT, Claude) predicting tokens from a prompt; limited context window, can hallucinate, knowledge cut-off.
- **RAG (Retrieval-Augmented Generation)**: ground the LLM in your data: (1) **ingest** - chunk documents, create **embeddings**, store in a **vector DB** (Vertex AI Vector Search, pgvector, Pinecone, Elasticsearch); (2) **retrieve** - embed the user query, similarity search top-k chunks (optionally hybrid keyword + vector, re-ranking); (3) **augment** - put chunks into the prompt; (4) **generate** - the LLM answers using that context with citations. Benefits: fresh/private knowledge, fewer hallucinations, no retraining.
- **Guardrails**: controls around the model - input filters (prompt-injection/PII detection), output validation (schema/JSON check, toxicity, grounding/citation check, "answer only from context"), topic restrictions, rate/cost limits, human-in-the-loop for risky actions, audit logging, least-privilege tool access. Tools: Vertex AI safety filters/Model Armor, NeMo Guardrails, Guardrails AI, Azure AI Content Safety.
- **Google Cloud stack**: **Vertex AI** (Gemini models, Model Garden, Agent Builder, Vector Search, evaluation), GKE/Cloud Run for services, Cloud Storage/BigQuery for data, Pub/Sub, IAM + VPC-SC for security.
- From a Java backend: Spring AI / LangChain4j client -> embedding + vector store + chat model.
```java
// Spring AI style RAG sketch
List<Document> ctx = vectorStore.similaritySearch(SearchRequest.builder().query(question).topK(4).build());
String answer = chatClient.prompt()
        .system("Answer ONLY from the provided context. If unknown say 'I don't know'.")
        .user(u -> u.text("Context:\n{ctx}\n\nQuestion: {q}").param("ctx", join(ctx)).param("q", question))
        .call().content();
```
Be honest in the interview about your actual depth - say what you've built vs. studied.

---

# 16. Problem 1: Spiral Matrix Generation

**Task**: given N, build an N x N matrix with 1..N² filled in a clockwise spiral. For N=5:
```
 1  2  3  4  5
16 17 18 19  6
15 24 25 20  7
14 23 22 21  8
13 12 11 10  9
```
**Approach**: four shrinking boundaries; fill top row -> right col -> bottom row -> left col; after each side move that boundary inward; stop when all N² numbers are placed. O(N²) time, O(1) extra space.

```java
public final class SpiralMatrix {

    public static int[][] generate(int n) {
        if (n <= 0) throw new IllegalArgumentException("N must be positive");
        int[][] m = new int[n][n];
        int top = 0, bottom = n - 1, left = 0, right = n - 1;
        int value = 1;

        while (top <= bottom && left <= right) {
            for (int c = left; c <= right; c++)  m[top][c] = value++;          // left  -> right
            top++;
            for (int r = top; r <= bottom; r++)  m[r][right] = value++;        // top   -> bottom
            right--;
            if (top <= bottom) {
                for (int c = right; c >= left; c--) m[bottom][c] = value++;    // right -> left
                bottom--;
            }
            if (left <= right) {
                for (int r = bottom; r >= top; r--) m[r][left] = value++;      // bottom -> top
                left++;
            }
        }
        return m;
    }

    public static void print(int[][] m) {
        int width = String.valueOf(m.length * m.length).length();
        for (int[] row : m) {
            StringBuilder sb = new StringBuilder();
            for (int v : row) sb.append(String.format("%" + width + "d ", v));
            System.out.println(sb.toString().stripTrailing());
        }
    }

    public static void main(String[] args) {
        print(generate(5));
    }
}
```
**Alternative – direction-array approach** (easy to extend to non-square M x N):
```java
public static int[][] generateByDirection(int n) {
    int[][] m = new int[n][n];
    int[] dr = {0, 1, 0, -1}, dc = {1, 0, -1, 0};      // right, down, left, up
    int r = 0, c = 0, d = 0;
    for (int v = 1; v <= n * n; v++) {
        m[r][c] = v;
        int nr = r + dr[d], nc = c + dc[d];
        if (nr < 0 || nr >= n || nc < 0 || nc >= n || m[nr][nc] != 0) { d = (d + 1) % 4; nr = r + dr[d]; nc = c + dc[d]; }
        r = nr; c = nc;
    }
    return m;
}
```
**Edge cases / tests**: `N=1 -> [[1]]`; `N=2 -> [[1,2],[4,3]]`; odd N (center cell filled in the last loop; the `if (top <= bottom)` / `if (left <= right)` guards prevent overwriting); `N<=0` -> exception.
```java
@Test void n2() { assertArrayEquals(new int[][]{{1,2},{4,3}}, SpiralMatrix.generate(2)); }
@Test void n5CornersAndCenter() { int[][] m = SpiralMatrix.generate(5); assertEquals(25, m[2][2]); assertEquals(9, m[4][4]); assertEquals(13, m[4][0]); }
```
**Refactor note (the interview follow-up)**: if you first wrote a method returning `List<Integer>` (reading an *existing* matrix in spiral order), change the signature to `int[][] generate(int n)` and *write* `m[row][col] = value++` instead of `list.add(m[row][col])` - the loop structure is identical.

---

# 17. Problem 2: Grouping & Counting (Java 8 Streams)

**Task**: given 10 blog posts (3 NEWS, 3 REVIEW, 4 GUIDE), return `Map<BlogPostType, Long>` with the count per type. Expected: `{NEWS=3, REVIEW=3, GUIDE=4}`.

```java
public enum BlogPostType { NEWS, REVIEW, GUIDE }

public record BlogPost(String title, String author, BlogPostType type) {}

public final class BlogPostAnalytics {

    // Core solution
    public static Map<BlogPostType, Long> countByType(List<BlogPost> posts) {
        return posts.stream()
                .collect(Collectors.groupingBy(BlogPost::type, Collectors.counting()));
    }

    // Production variant: EnumMap (ordered by enum, compact) AND include types with zero posts
    public static Map<BlogPostType, Long> countByTypeComplete(List<BlogPost> posts) {
        Map<BlogPostType, Long> counts = posts.stream()
                .collect(Collectors.groupingBy(BlogPost::type, () -> new EnumMap<>(BlogPostType.class), Collectors.counting()));
        for (BlogPostType t : BlogPostType.values()) counts.putIfAbsent(t, 0L);
        return counts;
    }

    // Alternative with toMap + merge function
    public static Map<BlogPostType, Integer> viaToMap(List<BlogPost> posts) {
        return posts.stream().collect(Collectors.toMap(BlogPost::type, p -> 1, Integer::sum, () -> new EnumMap<>(BlogPostType.class)));
    }

    public static void main(String[] args) {
        List<BlogPost> posts = new ArrayList<>();
        for (int i = 1; i <= 3; i++) posts.add(new BlogPost("News " + i, "a", BlogPostType.NEWS));
        for (int i = 1; i <= 3; i++) posts.add(new BlogPost("Review " + i, "b", BlogPostType.REVIEW));
        for (int i = 1; i <= 4; i++) posts.add(new BlogPost("Guide " + i, "c", BlogPostType.GUIDE));

        System.out.println(countByType(posts));          // {GUIDE=4, NEWS=3, REVIEW=3}  (HashMap order not guaranteed)
        System.out.println(countByTypeComplete(posts));  // {NEWS=3, REVIEW=3, GUIDE=4}  (enum order)
    }
}
```
**Notes to say aloud**: `groupingBy` buckets by classifier, `counting()` is the downstream collector returning `Long`; default map is `HashMap` (unordered) -> use an `EnumMap`/`LinkedHashMap`/`TreeMap` supplier for a stable order; `groupingBy` omits types with no posts (hence the `putIfAbsent` loop); `null` type would throw NPE (the classifier must not return null); for huge lists `parallelStream()` with `groupingByConcurrent` is possible but rarely worth it; sort by count descending with `entrySet().stream().sorted(comparingByValue(reverseOrder()))`.
```java
@Test void countsPerType() {
    var posts = /* 3 NEWS, 3 REVIEW, 4 GUIDE */;
    assertEquals(Map.of(NEWS, 3L, REVIEW, 3L, GUIDE, 4L), BlogPostAnalytics.countByType(posts));
}
```
