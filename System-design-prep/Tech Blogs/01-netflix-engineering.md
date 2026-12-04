# Netflix Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Subscribers | 230+ million |
| Countries | 190+ |
| Daily Streaming Hours | 1 billion+ |
| Microservices | 1,000+ |
| AWS Regions | Multiple (global) |
| Peak Traffic | ~15% of global internet bandwidth |

**Engineering Culture:** Netflix pioneered the "Freedom and Responsibility" culture, emphasizing autonomy, innovation, and learning from failure. They're famous for open-sourcing critical infrastructure tools.

---

## Famous Engineering Challenges

### Challenge 1: Chaos Engineering (Chaos Monkey & Simian Army)

**Problem:**
In 2010-2011, Netflix migrated from their own data centers to AWS. Cloud infrastructure is inherently unreliable—instances can fail at any time. Netflix needed to ensure their system could survive random failures without manual intervention.

Traditional approach: Hope nothing fails, scramble when it does.

**Solution: Chaos Monkey**

Netflix created Chaos Monkey, a tool that randomly terminates instances in production during business hours. This forced engineers to build resilient systems from the start.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        CHAOS ENGINEERING ARCHITECTURE                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   ┌─────────────────┐                                                       │
│   │  Chaos Monkey   │ ─── Randomly terminates EC2 instances                 │
│   │  (Instance)     │                                                       │
│   └─────────────────┘                                                       │
│                                                                             │
│   ┌─────────────────┐                                                       │
│   │  Latency Monkey │ ─── Introduces artificial delays in REST calls        │
│   │                 │                                                       │
│   └─────────────────┘                                                       │
│                                                                             │
│   ┌─────────────────┐                                                       │
│   │ Conformity      │ ─── Finds instances not following best practices      │
│   │ Monkey          │                                                       │
│   └─────────────────┘                                                       │
│                                                                             │
│   ┌─────────────────┐                                                       │
│   │  Chaos Kong     │ ─── Simulates entire AWS region failure               │
│   │  (Region)       │                                                       │
│   └─────────────────┘                                                       │
│                                                                             │
│                         THE SIMIAN ARMY                                     │
│                                                                             │
│   Principle: "The best way to avoid failure is to fail constantly"          │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Java-based Chaos Monkey
- Spinnaker for deployment orchestration
- AWS Auto Scaling Groups (ASG) for automatic recovery
- Custom monitoring via Atlas (time-series DB)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Manual testing | Doesn't catch real production failure modes |
| Staging-only chaos | Production has different traffic patterns, data |
| Scheduled maintenance windows | Real failures don't wait for convenient times |

**Key Insight:** Chaos Engineering evolved into a discipline with principles:
1. Build a hypothesis around steady state behavior
2. Vary real-world events (server crashes, network failures)
3. Run experiments in production
4. Automate experiments to run continuously

---

### Challenge 2: Hystrix Circuit Breaker Pattern

**Problem:**
Netflix's microservices architecture means hundreds of services calling each other. If one downstream service fails or becomes slow, it can cascade and bring down the entire system (cascading failures).

```
Without Circuit Breaker:
                                    
  Service A ──► Service B ──► Service C (slow/failing)
      │                            │
      │         All threads        │
      │         waiting...         │
      ▼                            ▼
  Thread pool                  Timeout after 30s
  exhausted                    × 100 requests
      │                            │
      ▼                            ▼
  Service A                    Cascade failure
  becomes slow                 propagates back
```

**Solution: Hystrix**

Hystrix implements the circuit breaker pattern—when a service starts failing, Hystrix "opens" the circuit and fails fast, returning a fallback response instead of waiting.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      HYSTRIX CIRCUIT BREAKER                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│                        ┌─────────────────┐                                  │
│                        │     CLOSED      │                                  │
│                        │  (Normal flow)  │                                  │
│                        └────────┬────────┘                                  │
│                                 │                                           │
│                    Failure threshold exceeded                               │
│                    (e.g., 50% failures in 10 requests)                      │
│                                 │                                           │
│                                 ▼                                           │
│                        ┌─────────────────┐                                  │
│                        │      OPEN       │                                  │
│                        │  (Fail fast)    │ ◄── Returns fallback immediately │
│                        │  5 sec timeout  │                                  │
│                        └────────┬────────┘                                  │
│                                 │                                           │
│                        After timeout                                        │
│                                 │                                           │
│                                 ▼                                           │
│                        ┌─────────────────┐                                  │
│                        │   HALF-OPEN     │                                  │
│                        │ (Test request)  │                                  │
│                        └────────┬────────┘                                  │
│                                 │                                           │
│               ┌─────────────────┴─────────────────┐                         │
│               │                                   │                         │
│          Success                              Failure                       │
│               │                                   │                         │
│               ▼                                   ▼                         │
│        Back to CLOSED                       Back to OPEN                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

Hystrix Command Pattern:

┌─────────────────────────────────────────────────────────────────────────────┐
│   Request ──► Hystrix Command ──► Thread Pool ──► Actual Service Call      │
│                     │                                     │                 │
│                     │                                     │                 │
│               ┌─────▼─────┐                        ┌──────▼──────┐          │
│               │ Fallback  │ ◄─────────────────────│   Timeout   │          │
│               │ Response  │                        │  (default   │          │
│               │           │                        │   1000ms)   │          │
│               └───────────┘                        └─────────────┘          │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Hystrix (Java library, now in maintenance mode)
- Hystrix Dashboard for real-time monitoring
- Turbine for aggregating metrics across instances
- Successor: Resilience4j (lighter weight)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Infinite timeouts | Threads pile up, cascade failures |
| No fallbacks | Poor user experience during outages |
| Retry storms | Makes problems worse under load |

**Configuration Example:**
```java
@HystrixCommand(
    fallbackMethod = "getDefaultRecommendations",
    commandProperties = {
        @HystrixProperty(name = "execution.isolation.thread.timeoutInMilliseconds", value = "1000"),
        @HystrixProperty(name = "circuitBreaker.requestVolumeThreshold", value = "10"),
        @HystrixProperty(name = "circuitBreaker.errorThresholdPercentage", value = "50"),
        @HystrixProperty(name = "circuitBreaker.sleepWindowInMilliseconds", value = "5000")
    }
)
public List<Movie> getRecommendations(String userId) {
    return recommendationService.getForUser(userId);
}

public List<Movie> getDefaultRecommendations(String userId) {
    return cachedTopMovies; // Fallback to cached popular content
}
```

---

### Challenge 3: Zuul API Gateway

**Problem:**
With 1,000+ microservices, Netflix needed a single entry point that could:
- Route requests to appropriate services
- Handle authentication/authorization
- Perform load balancing
- Enable canary deployments
- Collect metrics

**Solution: Zuul Gateway**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           ZUUL GATEWAY ARCHITECTURE                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Client Request                                                            │
│        │                                                                    │
│        ▼                                                                    │
│   ┌─────────────────────────────────────────────────────────────────────┐  │
│   │                         ZUUL GATEWAY                                 │  │
│   │                                                                      │  │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐               │  │
│   │  │  PRE-FILTERS │  │ROUTING FILTER│  │ POST-FILTERS │               │  │
│   │  │              │  │              │  │              │               │  │
│   │  │ - Auth       │  │ - Service    │  │ - Logging    │               │  │
│   │  │ - Rate limit │  │   discovery  │  │ - Metrics    │               │  │
│   │  │ - Request ID │  │ - Load       │  │ - Headers    │               │  │
│   │  │ - Logging    │  │   balancing  │  │ - Compress   │               │  │
│   │  └──────────────┘  └──────────────┘  └──────────────┘               │  │
│   │         │                 │                 │                        │  │
│   │         ▼                 ▼                 ▼                        │  │
│   │  ┌─────────────────────────────────────────────────────────────┐    │  │
│   │  │                    FILTER CHAIN                              │    │  │
│   │  │  Request ──► Pre ──► Routing ──► Post ──► Response          │    │  │
│   │  └─────────────────────────────────────────────────────────────┘    │  │
│   │                                                                      │  │
│   └─────────────────────────────────────────────────────────────────────┘  │
│                               │                                             │
│         ┌─────────────────────┼─────────────────────┐                      │
│         ▼                     ▼                     ▼                      │
│   ┌───────────┐        ┌───────────┐        ┌───────────┐                 │
│   │ Service A │        │ Service B │        │ Service C │                 │
│   │ (Movies)  │        │ (Ratings) │        │ (Users)   │                 │
│   └───────────┘        └───────────┘        └───────────┘                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

Zuul 2 (Async/Non-blocking):

┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│   Zuul 1 (Blocking)              │    Zuul 2 (Non-blocking)                │
│   ─────────────────              │    ──────────────────────               │
│                                  │                                          │
│   Thread-per-request             │    Event loop (Netty)                   │
│   200 threads = 200 concurrent   │    Few threads handle thousands         │
│   Blocking I/O                   │    Async I/O (ProxyEndpoint)            │
│   Simple to understand           │    Better throughput at scale           │
│                                  │                                          │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Zuul 1: Servlet-based, blocking
- Zuul 2: Netty-based, non-blocking (10x throughput improvement)
- Eureka for service discovery
- Ribbon for client-side load balancing
- Archaius for dynamic configuration

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Hardware load balancers | Can't deploy dynamic routing rules |
| NGINX | Limited dynamic configuration, no JVM integration |
| AWS ELB alone | No application-level routing logic |

---

### Challenge 4: EVCache (Distributed Caching)

**Problem:**
Netflix serves billions of requests daily. Database queries are expensive. They needed a caching layer that could:
- Handle millions of requests per second
- Survive AWS zone failures
- Provide consistent low latency globally

**Solution: EVCache (Ephemeral Volatile Cache)**

EVCache is Netflix's distributed caching solution built on top of Memcached.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        EVCACHE ARCHITECTURE                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│                              Application                                     │
│                                  │                                          │
│                                  ▼                                          │
│                         ┌───────────────┐                                   │
│                         │ EVCache Client│                                   │
│                         │               │                                   │
│                         │ - Write to all│                                   │
│                         │   zones       │                                   │
│                         │ - Read from   │                                   │
│                         │   local zone  │                                   │
│                         │   first       │                                   │
│                         └───────┬───────┘                                   │
│                                 │                                           │
│         ┌───────────────────────┼───────────────────────┐                  │
│         │                       │                       │                  │
│         ▼                       ▼                       ▼                  │
│  ┌─────────────┐        ┌─────────────┐        ┌─────────────┐            │
│  │   Zone A    │        │   Zone B    │        │   Zone C    │            │
│  │  Memcached  │        │  Memcached  │        │  Memcached  │            │
│  │  Cluster    │        │  Cluster    │        │  Cluster    │            │
│  │             │        │             │        │             │            │
│  │  ┌───┬───┐  │        │  ┌───┬───┐  │        │  ┌───┬───┐  │            │
│  │  │ M │ M │  │        │  │ M │ M │  │        │  │ M │ M │  │            │
│  │  └───┴───┘  │        │  └───┴───┘  │        │  └───┴───┘  │            │
│  │  ┌───┬───┐  │        │  ┌───┬───┐  │        │  ┌───┬───┐  │            │
│  │  │ M │ M │  │        │  │ M │ M │  │        │  │ M │ M │  │            │
│  │  └───┴───┘  │        │  └───┴───┘  │        │  └───┴───┘  │            │
│  └─────────────┘        └─────────────┘        └─────────────┘            │
│                                                                             │
│  Write Path: Write to ALL zones (consistency)                              │
│  Read Path: Read from LOCAL zone first (latency)                           │
│             If miss, try other zones                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘

EVCache Scale Numbers:
- 10+ million operations per second
- 30+ Terabytes of data
- Millisecond latency (P99 < 5ms)
- Used by: Playback, Search, Recommendations, Account
```

**Tech Stack:**
- Memcached (storage engine)
- Custom EVCache client (Java)
- Consistent hashing for distribution
- Spymemcached as underlying driver

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Redis | Memcached simpler, Netflix already invested in it |
| AWS ElastiCache | Need more control over topology |
| Local caching only | Doesn't survive instance restarts |

---

### Challenge 5: Data Pipeline (Keystone)

**Problem:**
Netflix generates massive amounts of event data: viewing history, playback events, A/B test data, operational metrics. They needed to:
- Collect events from millions of devices
- Process in real-time and batch
- Handle 8+ million events per second
- Ensure no data loss

**Solution: Keystone Pipeline**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      KEYSTONE DATA PIPELINE                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Data Sources (8M+ events/sec)                                             │
│   ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐                              │
│   │ TV  │  │Phone│  │ Web │  │Micro│  │ CDN │                              │
│   │ App │  │ App │  │Client│ │svc  │  │Logs │                              │
│   └──┬──┘  └──┬──┘  └──┬──┘  └──┬──┘  └──┬──┘                              │
│      │        │        │        │        │                                  │
│      └────────┴────────┴────────┴────────┘                                  │
│                        │                                                    │
│                        ▼                                                    │
│              ┌─────────────────┐                                            │
│              │   KAFKA         │                                            │
│              │   (Fronting)    │                                            │
│              │                 │                                            │
│              │  - 4000+ topics │                                            │
│              │  - 700B msgs/day│                                            │
│              └────────┬────────┘                                            │
│                       │                                                     │
│         ┌─────────────┼─────────────┐                                      │
│         │             │             │                                      │
│         ▼             ▼             ▼                                      │
│  ┌────────────┐ ┌────────────┐ ┌────────────┐                              │
│  │  REAL-TIME │ │   BATCH    │ │  ROUTING   │                              │
│  │  Flink     │ │  Spark     │ │  Service   │                              │
│  │            │ │            │ │            │                              │
│  │ - Alerts   │ │ - ETL      │ │ - Filter   │                              │
│  │ - Metrics  │ │ - Aggregate│ │ - Transform│                              │
│  │ - Stream   │ │ - ML Train │ │ - Route    │                              │
│  └────────────┘ └────────────┘ └────────────┘                              │
│         │             │             │                                      │
│         ▼             ▼             ▼                                      │
│  ┌────────────┐ ┌────────────┐ ┌────────────┐                              │
│  │  Atlas     │ │  S3/HDFS   │ │  Kafka     │                              │
│  │ (Metrics)  │ │  (Data     │ │  (Routing) │                              │
│  │            │ │   Lake)    │ │            │                              │
│  └────────────┘ └────────────┘ └────────────┘                              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Apache Kafka (message bus)
- Apache Flink (stream processing)
- Apache Spark (batch processing)
- S3 + Iceberg (data lake)
- Atlas (time-series metrics)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| AWS Kinesis | Less control, vendor lock-in concerns |
| RabbitMQ | Doesn't scale to billions of messages |
| Storm | Flink has better exactly-once semantics |

---

## Key Takeaways for Interviews

1. **Chaos Engineering Principle:** "The best way to avoid failure is to fail constantly" — test resilience in production, not just staging.

2. **Circuit Breaker Pattern:** Essential for microservices. Know the three states: Closed → Open → Half-Open.

3. **API Gateway Responsibilities:** Auth, rate limiting, routing, logging, canary deployments. Understand filter chains.

4. **Multi-Zone Caching Strategy:** Write to all zones (consistency), read from local (latency). Handle zone failures gracefully.

5. **Netflix's Scale Numbers:**
   - 1,000+ microservices
   - 8M+ events/second ingested
   - 10M+ cache ops/second
   - 230M+ subscribers
   - ~15% of global internet traffic

6. **Open Source Contributions:** Chaos Monkey, Hystrix, Zuul, Eureka, Ribbon, EVCache, Conductor — understand what each solves.

---

## References

- Netflix Tech Blog: https://netflixtechblog.com/
- Chaos Engineering Principles: https://principlesofchaos.org/
- Hystrix Wiki: https://github.com/Netflix/Hystrix/wiki
- Zuul 2: https://netflixtechblog.com/zuul-2-the-netflix-journey-to-asynchronous-non-blocking-systems-45947377fb5c
- EVCache: https://netflixtechblog.com/announcing-evcache-distributed-in-memory-datastore-for-cloud-c26a698c27f7
