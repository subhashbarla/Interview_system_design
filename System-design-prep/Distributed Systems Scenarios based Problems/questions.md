# Staff/Principal Interview Kit — Questions (index)

Scenario-based preparation for Staff and Principal backend / distributed-systems interviews. 240 production-failure and design scenarios across six domains, each with five follow-ups and a Senior-versus-Staff rubric. No textbook definitions: every question starts from symptoms, numbers and constraints.

Reference answers are indexed in [`answers.md`](answers.md).

## Question sheets

| # | Domain | IDs | Questions | Answers |
|---|---|---|---|---|
| 01 | Modern Java & Concurrency | J01–J40 | [01-java-concurrency-questions.md](01-java-concurrency-questions.md) | parts [1](01-java-concurrency-answers-part1.md), [2](01-java-concurrency-answers-part2.md), [3](01-java-concurrency-answers-part3.md), [4](01-java-concurrency-answers-part4.md) |
| 02 | Databases & Distributed Data | D01–D40 | [02-databases-distributed-data-questions.md](02-databases-distributed-data-questions.md) | parts [1](02-databases-distributed-data-answers-part1.md), [2](02-databases-distributed-data-answers-part2.md), [3](02-databases-distributed-data-answers-part3.md), [4](02-databases-distributed-data-answers-part4.md) |
| 03 | Spring Ecosystem | S01–S40 | [03-spring-ecosystem-questions.md](03-spring-ecosystem-questions.md) | parts [1](03-spring-ecosystem-answers-part1.md), [2](03-spring-ecosystem-answers-part2.md), [3](03-spring-ecosystem-answers-part3.md), [4](03-spring-ecosystem-answers-part4.md) |
| 04 | Edge, Networking & Resilience | N01–N40 | [04-edge-networking-resilience-questions.md](04-edge-networking-resilience-questions.md) | parts [1](04-edge-networking-resilience-answers-part1.md), [2](04-edge-networking-resilience-answers-part2.md), [3](04-edge-networking-resilience-answers-part3.md), [4](04-edge-networking-resilience-answers-part4.md) |
| 05 | Cloud, Containers & Event-Driven Architecture | C01–C40 | [05-cloud-containers-eda-questions.md](05-cloud-containers-eda-questions.md) | parts [1](05-cloud-containers-eda-answers-part1.md), [2](05-cloud-containers-eda-answers-part2.md), [3](05-cloud-containers-eda-answers-part3.md), [4](05-cloud-containers-eda-answers-part4.md) |
| 06 | CI/CD, Code Quality & Observability | O01–O40 | [06-cicd-quality-observability-questions.md](06-cicd-quality-observability-questions.md) | parts [1](06-cicd-quality-observability-answers-part1.md), [2](06-cicd-quality-observability-answers-part2.md), [3](06-cicd-quality-observability-answers-part3.md), [4](06-cicd-quality-observability-answers-part4.md) |

## How to use this kit

1. **Answer out loud, timed.** Read one scenario, speak for 3–5 minutes on the ask, then take the follow-ups one at a time without reading ahead. Staff interviews are graded on what you say unprompted.
2. **Commit before you check.** Write down your one-paragraph answer and your trade-off decision before opening the answer file.
3. **Grade against the rubric below**, then against the question's own Senior / Staff lines.
4. **Log misses by theme, not by question.** If you missed "no deadline on a wait" in J06, you will miss it in N27 too. The themes repeat on purpose.
5. **Re-attempt after 3 days and after 10 days.** A scenario is done when you can give the Staff answer cold, with numbers.

Suggested order if time is short: N21–N31 and N36–N39 (resilience fundamentals), D08–D20 and D27–D33 (consistency, replication, distributed transactions), J01–J08 and J14–J20 (virtual threads, GC), S16–S22 (pooling and transactions), C22–C29 (Kubernetes), O34–O39 (SLOs and incidents). Then fill in the rest by weakest area.

## Global grading rubric: Senior versus Staff

Score each dimension 1–4 per question. A Staff-level answer averages 3 or more with no dimension at 1.

| Dimension | 1 — Below bar | 2 — Senior | 3 — Staff | 4 — Principal |
|---|---|---|---|---|
| **Mechanism** | Names a fix without explaining why the system misbehaves | Explains the immediate cause correctly | Explains the cause from first principles (runtime, kernel, protocol, storage engine) and uses the scenario's numbers | Predicts second-order effects and where the model stops being accurate |
| **Diagnosis** | Guesses; changes things to see what happens | Knows the main tool or metric | States a hypothesis, the evidence that would confirm or refute it, and the order of checks | Designs the observability so the question answers itself next time |
| **Trade-offs** | Presents one option as obviously right | Lists alternatives | Compares options on cost, risk and reversibility, picks one and says when the choice would flip | Quantifies the comparison and names what is being given up for the business |
| **Failure thinking** | Stops at the fix | Mentions testing and monitoring | Says how the fix itself fails, what the blast radius is and how it is contained | Removes the class of failure and proves it with a drill or gate |
| **Scope and influence** | Fixes this instance in this service | Fixes it and documents it | Turns it into a default, guardrail or platform capability for the organisation; knows who must agree | Sets direction across teams, sequences the change and decides what not to do |
| **Communication** | Wanders; no structure | Clear but bottom-up | Leads with the answer, then mechanism, then options; checks assumptions | Adjusts depth to the audience and handles pushback without losing the thread |

**What interviewers listen for at Staff level**

- You state assumptions and do the arithmetic (capacity, amplification factors, time to exhaust a budget).
- You separate mitigation ("stop the bleeding in the next ten minutes") from the durable fix.
- You say what you would *not* do and why.
- You name the owner of each change and the cost of asking for it.
- You change your answer when the interviewer changes a constraint, and you say what changed.

**Common ways strong Senior engineers miss the Staff bar**

- A correct fix with no mechanism ("add a circuit breaker").
- Tool knowledge without a decision ("we could use A or B or C").
- A local fix where the scenario clearly describes an organisational pattern.
- No mention of how the change is rolled out, verified or reversed.

## Full question list

### Modern Java & Concurrency — [01-java-concurrency-questions.md](01-java-concurrency-questions.md)


**Virtual threads**

- J01 — Throughput collapses after enabling virtual threads
- J02 — Virtual threads took the database down
- J03 — Heap usage doubles after the virtual-thread migration
- J04 — "JDK 24 fixed pinning, revert the ReentrantLock rewrites"
- J05 — CPU-bound work on virtual threads starves the service
- J06 — 400,000 hung requests and an empty thread dump
- J07 — "We limit load with a pool of 200 virtual threads"
- J08 — Rewrite 60 WebFlux services onto virtual threads?

**Structured Concurrency and Scoped Values**

- J09 — Fan-out endpoint keeps working after the client has gone
- J10 — A preview API changed under you between LTS releases
- J11 — Tenant context leaks between requests
- J12 — Hedged reads that will not die
- J13 — Partial results under a deadline

**Garbage collection and memory**

- J14 — Two-second G1 pauses on a 32 GB heap
- J15 — Allocation stalls after moving to ZGC
- J16 — OOMKilled with the heap at 60%
- J17 — p99 spikes with no GC pause to blame
- J18 — Old generation grows 1% a day
- J19 — One collector does not fit three workloads
- J20 — A 2-CPU limit and 40 ms pauses that become 400 ms
- J21 — Cut the memory bill by 20% without changing code

**Lock-free programming and the Java Memory Model**

- J22 — The lock-free stack that loses nodes
- J23 — Metrics counters that throttle a 64-core machine
- J24 — False sharing in a ring buffer
- J25 — Works on x86, breaks on Graviton
- J26 — `computeIfAbsent` froze the cache
- J27 — The read-write lock that made reads slower
- J28 — Single writer or lock-free: design a sequencer

**Executors, CompletableFuture and liveness failures**

- J29 — A pool that deadlocks without any locks
- J30 — One blocking call in the common pool
- J31 — The thread pool that never grows
- J32 — Transfers that deadlock, then livelock
- J33 — Scheduled jobs that silently stop
- J34 — Deploys drop in-flight work

**JVM internals and tooling**

- J35 — Every deploy has a five-minute latency cliff
- J36 — Metaspace grows until the pod dies
- J37 — "CodeCache is full. Compiler has been disabled."
- J38 — `OutOfMemoryError: Direct buffer memory` at peak
- J39 — Find a 25% CPU regression in production
- J40 — Moving 300 services from JDK 17 to 25

### Databases & Distributed Data — [02-databases-distributed-data-questions.md](02-databases-distributed-data-questions.md)


**Indexing, query plans and storage engines**

- D01 — The query that went from 5 ms to 40 s overnight
- D02 — Page 5,000 of the admin list takes 30 seconds
- D03 — Adding an index took the site down
- D04 — Random UUID primary keys and collapsing insert throughput
- D05 — B-tree or LSM for 200,000 writes per second
- D06 — `LIKE '%term%'` and JSON filters at 3,000 queries per second
- D07 — The index that made updates three times slower

**Isolation levels, MVCC and locking**

- D08 — Two customers booked the same seat
- D09 — Balances that drift by a few cents
- D10 — SERIALIZABLE turned on, 30% of transactions now fail
- D11 — Fifty deadlocks a minute in MySQL
- D12 — One forgotten transaction froze the release
- D13 — A job queue built on a table
- D14 — A report whose totals do not add up

**Replication and failover**

- D15 — "I saved my profile and it shows the old one"
- D16 — Replica lag reaches 40 minutes every night
- D17 — Failover lost eight seconds of payments
- D18 — Two primaries for eleven minutes
- D19 — Active-active across regions quietly loses updates
- D20 — The database failed over in 30 seconds; the application was down for 12 minutes

**Sharding**

- D21 — Choosing a shard key for a 4 TB orders table
- D22 — One shard at 95% CPU, fifteen idle
- D23 — Going from 16 to 64 shards with no downtime
- D24 — Looking up a user by email in a database sharded by user ID
- D25 — IDs that collide, and IDs that go backwards
- D26 — "We need to shard" — do we?

**Distributed transactions**

- D27 — The order was saved but the event was never sent
- D28 — The outbox became the outage
- D29 — The coordinator died and rows stayed locked for three hours
- D30 — The compensation failed
- D31 — Charged twice
- D32 — "Kafka gives us exactly-once, so we are fine"
- D33 — The lock expired during a GC pause

**NoSQL internals**

- D34 — Cassandra reads time out after a mass delete
- D35 — DynamoDB throttles at 30% of provisioned capacity
- D36 — Deleted data came back
- D37 — Redis was the cache, then the session store, then the system of record

**Latency versus throughput and operations**

- D38 — From 5,000 to 100,000 rows per second
- D39 — Forty gigabytes of table, six gigabytes of data
- D40 — Changing a column on an 800-million-row table with no downtime

### Spring Ecosystem — [03-spring-ecosystem-questions.md](03-spring-ecosystem-questions.md)


**Spring Boot internals and lifecycle**

- S01 — Ninety-five seconds to start, and Kubernetes keeps killing it
- S02 — A database blip restarted all eighty pods
- S03 — Every rolling deploy produces a burst of 502s
- S04 — Adding one dependency changed production behaviour
- S05 — The actuator endpoint on the public internet
- S06 — Turning on virtual threads in Spring Boot

**Spring Data JPA and Hibernate**

- S07 — One endpoint, 1,201 queries
- S08 — The pool is exhausted and nobody is running a query
- S09 — A read-only export that takes twelve seconds and issues updates
- S10 — `saveAll` of 100,000 rows takes four minutes
- S11 — The second-level cache keeps serving yesterday's prices
- S12 — The cache expired and the database fell over
- S13 — `OptimisticLockingFailureException` at 400 per minute
- S14 — The entity that serialised half the database
- S15 — A paged search that spends most of its time counting

**Connection pooling and @Transactional**

- S16 — 300 pods × 50 connections
- S17 — A slow payment provider exhausted the connection pool
- S18 — The transaction that did not roll back
- S19 — `REQUIRES_NEW` deadlocked the pool
- S20 — Read-only transactions routed to replicas return stale data
- S21 — The event was published; the transaction rolled back
- S22 — One transaction around two million rows

**Spring Security, OAuth2/OIDC and zero trust**

- S23 — The identity provider rotated its keys and every service returned 401
- S24 — A stolen token stays valid for twenty-four hours
- S25 — One platform, four kinds of client
- S26 — Passing the user's token down the chain
- S27 — "Everything inside the VPC is trusted"
- S28 — Changing the ID in the URL showed another tenant's invoice
- S29 — "We use JWTs, so CSRF is disabled"
- S30 — After the Spring Boot 3 upgrade, an admin endpoint was public

**Spring Cloud**

- S31 — The gateway's latency climbs until it stops
- S32 — The config server was down, so nothing could start
- S33 — Calls keep going to instances that died ninety seconds ago
- S34 — Retry, circuit breaker and time limiter, in the wrong order
- S35 — A slow listener, endless rebalances and one poison message

**REST API design and idempotency**

- S36 — Implementing idempotency keys for `POST /payments`
- S37 — Removing one field broke three partners
- S38 — A four-minute request behind a sixty-second gateway
- S39 — Two editors, one record, last save wins
- S40 — A bulk endpoint where 3 of 500 items fail

### Edge, Networking & Resilience — [04-edge-networking-resilience-questions.md](04-edge-networking-resilience-questions.md)


**Load balancers**

- N01 — The load balancer is the thing that went down
- N02 — All backends "unhealthy" at once
- N03 — The new pods get no traffic
- N04 — One request in a thousand gets a 502
- N05 — Round robin sent a third of the traffic to a broken instance
- N06 — Losing one availability zone took the whole service down
- N07 — Sticky sessions, hot instances and a reconnect storm
- N08 — Connections fail at about 28,000 concurrent

**API gateways**

- N09 — The API gateway is down. What happens?
- N10 — A routing change broke every API in thirty seconds
- N11 — Authentication at the edge, and a way around it
- N12 — The gateway became the monolith
- N13 — Uploads, streams and slow clients at the gateway

**DNS and multi-region routing**

- N14 — The DNS failover that took forty minutes
- N15 — The DNS provider is down and so are you
- N16 — Intermittent five-second delays inside Kubernetes
- N17 — Evacuating a region overloaded the others
- N18 — A DNS-based cutover you cannot roll back quickly

**TLS and connection-level failures**

- N19 — The certificate expired at 00:00
- N20 — HTTP/2 connections that stall, reset and hang

**Circuit breakers, bulkheads and load shedding**

- N21 — One slow dependency took down the whole product
- N22 — The circuit breaker that made the outage bigger
- N23 — At twice capacity, successful throughput fell to zero
- N24 — The fallback that had never run
- N25 — Static concurrency limits that are always wrong

**Timeouts and retries**

- N26 — Three layers, three retries each
- N27 — The caller gave up at one second; the callee worked for five
- N28 — Recovery waves every thirty seconds
- N29 — The request timed out. Did the payment happen?
- N30 — A page that fans out to a hundred backends
- N31 — A buggy app version is attacking you

**Rate limiting**

- N32 — A limit of 100 per minute that allows 200
- N33 — The rate limiter's Redis is slow, so every request is slow
- N34 — One tenant used the whole platform's capacity
- N35 — 400,000 requests per second from 80,000 addresses

**Backpressure, queueing and metastable failures**

- N36 — The trigger is gone but the outage continues
- N37 — The cache restarted cold and the database followed it down
- N38 — The queue is six hours behind
- N39 — "We are only at 70% CPU"
- N40 — Starting everything from zero

### Cloud, Containers & Event-Driven Architecture — [05-cloud-containers-eda-questions.md](05-cloud-containers-eda-questions.md)


**SQS and SNS**

- C01 — The same message is processed three times
- C02 — Two million messages in the dead-letter queue
- C03 — Strict ordering at 3,000 messages per second
- C04 — Fan-out where one subscriber silently misses events
- C05 — Queue, topic, bus or stream?
- C06 — The weekend outage that deleted the backlog

**Lambda**

- C07 — A Java Lambda with six-second cold starts
- C08 — One function starved every other function
- C09 — One bad message, ten duplicates
- C10 — A stream consumer stuck on one record
- C11 — Is this workload right for Lambda?

**IAM and VPC**

- C12 — From SSRF to the whole data lake
- C13 — `AccessDenied`, and six places it could come from
- C14 — An access key in a public repository
- C15 — The NAT gateway bill
- C16 — "It times out" — security group, NACL, route or DNS?
- C17 — The cluster ran out of IP addresses

**Docker and images**

- C18 — A 1.8 GB image and six-minute builds
- C19 — The container ignores SIGTERM
- C20 — Secrets in layers, root in containers
- C21 — "It worked yesterday": the same tag, a different image

**Kubernetes**

- C22 — Pods are Pending while the cluster is 40% used
- C23 — CPU throttling at 30% average utilisation
- C24 — A memory leak in one pod evicted twenty others
- C25 — A bad release reached 100% of pods
- C26 — A node upgrade took down the quorum
- C27 — The autoscaler reacts four minutes too late
- C28 — Spot capacity vanished and the node autoscaler made it worse
- C29 — A node died and its pods did not come back for five minutes
- C30 — A batch namespace starved production
- C31 — The control plane is down. What still works?
- C32 — Should the database run in Kubernetes?

**Service mesh**

- C33 — The sidecar starts last and stops first
- C34 — Enabling strict mTLS broke a third of traffic
- C35 — Do we need a service mesh at all?

**Event-driven design**

- C36 — `OrderShipped` arrived before `OrderCreated`
- C37 — A renamed field crashed five consumers
- C38 — Event sourcing: the read model is behind, and rebuilding takes three days
- C39 — Nobody can draw the flow any more
- C40 — Replaying six months of events without re-sending six months of emails

### CI/CD, Code Quality & Observability — [06-cicd-quality-observability-questions.md](06-cicd-quality-observability-questions.md)


**Jenkins pipelines and CI platform**

- O01 — The Jenkins controller died and 400 engineers stopped shipping
- O02 — A 45-minute pipeline
- O03 — Thirty per cent of builds fail and pass on retry
- O04 — A shared-library change broke 600 pipelines
- O05 — Production credentials in a build log
- O06 — Two hundred builds waiting for an agent
- O07 — The controller restarted in the middle of a production deploy
- O08 — One hundred and eighty plugins and a critical advisory

**Deployment safety**

- O09 — The canary looked healthy; the full rollout did not
- O10 — Blue/green, and no way back
- O11 — Nine hundred feature flags
- O12 — The rollback made it worse
- O13 — Forty pods ran the same migration
- O14 — Quarterly releases and a change freeze
- O15 — Service A's new version went out before service B's

**SonarQube and code quality**

- O16 — The quality gate that nobody can pass
- O17 — Eighty per cent coverage, and the bug was in the covered code
- O18 — The quality gate adds twenty-five minutes to every pull request
- O19 — Two thousand "vulnerabilities" marked won't-fix
- O20 — A critical vulnerability in a library used "somewhere"
- O21 — Ranking teams by technical-debt days

**Datadog distributed tracing and telemetry cost**

- O22 — Traces that stop at the queue
- O23 — The failing request was not sampled
- O24 — The observability bill tripled
- O25 — Two seconds missing from the trace
- O26 — Three tools and two hours to connect one request
- O27 — Vendor agent or OpenTelemetry?

**Metrics, dashboards and alerting**

- O28 — The dashboard says 120 ms; customers say two seconds
- O29 — Four hundred pages a week
- O30 — An outage with no alert
- O31 — Instrumenting a new service from nothing
- O32 — Everything is green and users cannot log in
- O33 — Static thresholds on a weekly cycle

**SLOs, incidents and observability strategy**

- O34 — Define SLOs for checkout
- O35 — The alert fires on blips and misses slow burns
- O36 — The error budget is spent, and the launch is on Thursday
- O37 — An SLO for something with no requests
- O38 — Forty people on the call and nobody in charge
- O39 — "Root cause: human error"
- O40 — Your first ninety days: observability for 300 services
