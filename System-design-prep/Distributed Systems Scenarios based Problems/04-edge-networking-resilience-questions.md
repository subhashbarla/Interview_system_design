# 04 — Questions: Edge, Networking & Resilience (N01–N40)

**Self-test sheet. No answers here.**
Answers: `04-edge-networking-resilience-answers-part1.md` (N01–N10), `-part2.md` (N11–N20), `-part3.md` (N21–N30), `-part4.md` (N31–N40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** load balancers (N01–N08), API gateways (N09–N13), DNS and multi-region routing (N14–N18), TLS and connection-level failures (N19–N20), circuit breakers, bulkheads and load shedding (N21–N25), timeouts and retries (N26–N31), rate limiting (N32–N35), backpressure, queueing and metastable failures (N36–N40).

---

## Load balancers

### N01 — The load balancer is the thing that went down

**Scenario.** An on-premise platform fronts 120 services with a pair of HAProxy nodes in active–passive mode sharing a virtual IP. The active node's kernel hung; the passive node did not take over for nine minutes because both nodes thought they were primary at different moments. All traffic was lost. Leadership asks, "isn't the load balancer supposed to be the highly available part?"

**Ask.** Explain how a load-balancing tier is itself made highly available, and what happens to in-flight connections when a node dies.

**Follow-ups**
1. How does virtual-IP failover work, and what are its failure modes?
2. How do active–active designs work (ECMP, anycast, DNS across several load balancers)?
3. What happens to established TCP and TLS sessions on failover, and can state be shared?
4. How do managed cloud load balancers achieve this, and what can still fail?
5. How should clients behave so that a load-balancer failure is a blip?

**Senior answer:** runs redundant load balancers with a floating IP or uses a managed one.
**Staff answer:** compares failover mechanisms and their split-brain risks, explains connection-state loss and consistent hashing to limit it, layers DNS/anycast above L4 above L7, and designs client retry and connection re-establishment as part of availability.

### N02 — All backends "unhealthy" at once

**Scenario.** A health check calls `/health`, which queries the database. During a 20 s database slowdown, every instance failed three checks; the load balancer marked all 60 backends unhealthy and returned 503 for everything, including endpoints that do not use the database. Earlier in the year the opposite happened: an instance with a deadlocked worker pool kept passing a trivial `/ping` check and black-holed 1/60 of traffic for an hour.

**Ask.** Design health checking that avoids both failures.

**Follow-ups**
1. What should a load-balancer health check test, and what should it not?
2. What should the balancer do when all or most targets fail checks?
3. What is the difference between active checks and passive outlier detection?
4. How do check interval, thresholds and timeouts trade detection speed against flapping?
5. How do you catch "healthy but not working"?

**Senior answer:** makes the check shallow and adds thresholds.
**Staff answer:** separates process health from dependency health, uses fail-open (panic) thresholds, combines active checks with passive outlier ejection capped at a percentage, and adds end-to-end synthetic probes for grey failures.

### N03 — The new pods get no traffic

**Scenario.** A gRPC service scaled from 10 to 30 pods during a spike. The original 10 pods stayed at 95% CPU while the 20 new ones idled. Clients are other services holding long-lived HTTP/2 connections through a layer-4 load balancer (a Kubernetes `ClusterIP` service).

**Ask.** Explain why scaling did not help and give the options.

**Follow-ups**
1. At what level does a layer-4 balancer balance?
2. How does HTTP/2 multiplexing make this worse than HTTP/1.1?
3. Compare client-side load balancing, a layer-7 proxy or mesh, and connection age limits.
4. What does a headless service give a gRPC client?
5. How would you detect imbalance?

**Senior answer:** uses client-side balancing or a mesh for request-level balancing.
**Staff answer:** explains connection-level versus request-level balancing, weighs lookaside/xDS, sidecar proxies and `MAX_CONNECTION_AGE`, considers the reconnect cost, and monitors per-pod request distribution.

### N04 — One request in a thousand gets a 502

**Scenario.** An application behind a cloud application load balancer returns sporadic 502s, about 0.1%, uncorrelated with load or deploys. The application logs show nothing for the failed requests. The load balancer's idle timeout is 60 s; the application server's keep-alive timeout is 5 s.

**Ask.** Explain the race and fix it.

**Follow-ups**
1. Describe the sequence of packets that produces the 502.
2. Which side should have the longer idle timeout, and why?
3. Why are only some request types retried automatically?
4. What similar mismatches exist elsewhere in a request path (NAT gateways, proxies, client pools)?
5. How would you prove the diagnosis?

**Senior answer:** sets the backend keep-alive longer than the load balancer's idle timeout.
**Staff answer:** explains reuse of a connection the backend is closing, establishes the rule of timeouts increasing toward the backend, audits every hop, and confirms with load-balancer error reasons and packet captures.

### N05 — Round robin sent a third of the traffic to a broken instance

**Scenario.** Three instance sizes serve one pool. One instance has a degraded disk and responds in 4 s instead of 40 ms, but passes health checks. Round robin keeps sending it its share; with a least-connections algorithm tried earlier, a freshly started instance was flooded and fell over.

**Ask.** Choose a balancing strategy for heterogeneous, occasionally degraded backends.

**Follow-ups**
1. What are the failure modes of round robin, least connections and random?
2. What is "power of two choices", and why does it work?
3. What does slow start solve?
4. How does latency- or load-aware balancing behave when a backend fails fast?
5. How do weights get set and maintained?

**Senior answer:** uses least-request with slow start and outlier ejection.
**Staff answer:** explains herd behaviour with stale load information, picks power-of-two-choices with least-request and slow start, guards against fast-failing backends attracting traffic, and automates weights from capacity.

### N06 — Losing one availability zone took the whole service down

**Scenario.** A service runs in three zones at 70% utilisation each. One zone lost power. The remaining two received 50% more traffic each, went to 105%, and collapsed. Autoscaling tried to add capacity, but the control plane was throttled because every customer was doing the same.

**Ask.** Explain the capacity mathematics and design for zonal failure.

**Follow-ups**
1. How much headroom is needed to survive one zone of three, and what does it cost?
2. What is static stability, and why should recovery not depend on the control plane?
3. How does cross-zone load balancing affect the picture?
4. How do you take a zone out when it is impaired rather than dead?
5. How do stateful tiers (databases, caches, quorums) behave?

**Senior answer:** over-provisions so two zones can carry full load.
**Staff answer:** computes N+1 headroom, pre-provisions rather than relying on scaling during the event, uses zonal shift for grey failures, checks quorum placement and data-tier capacity, and rehearses zone evacuation.

### N07 — Sticky sessions, hot instances and a reconnect storm

**Scenario.** A chat product keeps 600,000 WebSocket connections across 40 instances with cookie-based stickiness. Some instances hold three times the average. A rolling deploy disconnects 15,000 clients at a time; they all reconnect within a second, and the new instances fall over, causing more disconnections.

**Ask.** Redesign connection distribution and deploy behaviour.

**Follow-ups**
1. Why does stickiness produce imbalance over time?
2. What state is tied to the instance, and how do you remove that dependency?
3. How should clients reconnect?
4. How do you drain long-lived connections during a deploy?
5. What protects an instance from a connection flood?

**Senior answer:** externalises session state and adds reconnect back-off with jitter.
**Staff answer:** separates connection termination from state, uses jittered reconnect with server-directed hints, paces draining, limits connection accept rate, and plans capacity for reconnect surges. See also `Interviews/32-solution-realtime-messaging-gateway.md`.

### N08 — Connections fail at about 28,000 concurrent

**Scenario.** A proxy tier calling one upstream address begins failing new connections with `Cannot assign requested address` once concurrency approaches 28,000. A separate fleet behind a NAT gateway sees intermittent connection timeouts to a third-party API at peak. Neither CPU nor memory is stressed.

**Ask.** Explain the limit and the options.

**Follow-ups**
1. What identifies a TCP connection, and where does the 28,000 figure come from?
2. What role does `TIME_WAIT` play?
3. How do connection pooling, keep-alive and HTTP/2 change the arithmetic?
4. What is different about port exhaustion at a NAT gateway?
5. Which metrics show you are close to the limit?

**Senior answer:** reuses connections and widens the port range.
**Staff answer:** explains the four-tuple and ephemeral range, removes churn with pooling and multiplexing, adds source or destination addresses where needed, and monitors port allocation errors at hosts and NAT.

---

## API gateways

### N09 — The API gateway is down. What happens?

**Scenario.** All external traffic for 200 APIs passes through one API gateway cluster in one region. The gateway uses Redis for rate limiting and calls an auth service on every request. Redis failed over; gateway worker threads blocked on Redis timeouts; the gateway stopped serving all 200 APIs for 22 minutes although every backend was healthy.

**Ask.** Analyse the gateway as a single point of failure and redesign it for a smaller blast radius.

**Follow-ups**
1. Which of the gateway's dependencies are on the request path, and what should happen when each fails?
2. Fail open or fail closed, per function?
3. How do you partition the gateway so one failure does not affect all APIs?
4. What do clients experience, and what can they do?
5. Is "bypass the gateway" a legitimate emergency procedure?

**Senior answer:** adds timeouts and fail-open for rate limiting, runs the gateway redundantly.
**Staff answer:** minimises synchronous dependencies in the data plane, decides failure policy per function (rate limit open, auth closed with cached validation), shards gateways by product or tier, and tests dependency failure regularly.

### N10 — A routing change broke every API in thirty seconds

**Scenario.** An engineer merged a gateway route with a malformed regular expression. The control plane pushed it to all gateway nodes worldwide within 30 s; every node's worker crashed on reload. Rolling back took 40 minutes because the deploy pipeline itself was routed through the gateway.

**Ask.** Design safe configuration delivery for the edge.

**Follow-ups**
1. Why is configuration at least as dangerous as code?
2. What validation can happen before rollout, and what cannot?
3. How do you stage a global configuration change?
4. What should a data-plane node do with a configuration it cannot apply?
5. How do you make sure the rollback path does not depend on the thing that is broken?

**Senior answer:** validates configuration in CI and rolls out gradually.
**Staff answer:** treats config as a deployment with canaries and automatic rollback on health signals, keeps last-known-good in the data plane, isolates per-route failures, and keeps an out-of-band path for control.

### N11 — Authentication at the edge, and a way around it

**Scenario.** The gateway validates JWTs and passes `X-User-Id` to services, which trust that header. A penetration tester found an internal load balancer address that reaches services directly and set the header themselves. Separately, the gateway's call to the auth service adds 40 ms to every request and its outages take the edge down.

**Ask.** Decide what is enforced at the edge and what in the services.

**Follow-ups**
1. What is the risk of trusting identity headers?
2. What should services verify themselves?
3. How do you remove the per-request auth call safely?
4. How do coarse-grained and fine-grained authorisation divide between gateway and service?
5. How do you prevent direct access to services?

**Senior answer:** validates tokens in services as well and locks down network paths.
**Staff answer:** uses the edge for coarse checks and the services for authoritative, object-level decisions; passes verifiable identity (signed token or mTLS-bound context); caches validation; and enforces network policy so the gateway cannot be bypassed. See also S26, S27.

### N12 — The gateway became the monolith

**Scenario.** Over three years the gateway accumulated 300 custom plugins: response aggregation, field renaming, partner-specific business rules, even a pricing calculation. One platform team owns it and has a six-week queue. A bug in one partner's transformation raised latency for everyone.

**Ask.** Define what belongs in a gateway and how to get back there.

**Follow-ups**
1. Which concerns are legitimately cross-cutting?
2. What is the backend-for-frontend pattern, and who owns it?
3. How do you isolate one route's or tenant's resource use from the others?
4. How do teams self-serve gateway configuration safely?
5. How do you migrate logic out without breaking clients?

**Senior answer:** limits the gateway to routing, auth, rate limiting and observability.
**Staff answer:** draws the line by ownership and change rate, moves aggregation to team-owned BFFs, provides guarded self-service, isolates per-route resources, and runs the extraction incrementally with traffic shadowing.

### N13 — Uploads, streams and slow clients at the gateway

**Scenario.** Through the gateway: 2 GB uploads fail after 60 s; server-sent event streams are cut every minute; a burst of clients sending headers one byte at a time tied up all workers; and gateway memory spikes when large responses are buffered.

**Ask.** Explain each from how a proxy handles bodies and timeouts, and set the policy.

**Follow-ups**
1. What does request and response buffering protect, and what does it cost?
2. Which timeouts exist on a proxy, and which one hit each case?
3. How should large uploads be handled?
4. How do you support streaming responses?
5. How do you defend against slow-client attacks?

**Senior answer:** tunes timeouts and buffer sizes per route.
**Staff answer:** separates header, body, idle and total timeouts; sends large uploads directly to object storage with signed URLs; disables buffering for streams; enforces minimum data rates and connection limits; and sets per-route classes.

---

## DNS and multi-region routing

### N14 — The DNS failover that took forty minutes

**Scenario.** The primary region failed. Health-checked DNS failover updated the record within 60 s; the TTL is 300 s. Yet 30% of traffic was still arriving at the dead region 40 minutes later, mostly from Java services, some enterprise customers and a few mobile carriers.

**Ask.** Explain every place the old answer survives and what a realistic DNS failover time is.

**Follow-ups**
1. Walk the resolution chain and the caches in it.
2. What do JVMs and connection pools do with resolved addresses?
3. What are the costs of very low TTLs?
4. What alternatives fail over without waiting for DNS?
5. How do you test the failover?

**Senior answer:** lowers TTLs and fixes JVM DNS caching.
**Staff answer:** distinguishes record TTL from client behaviour, recycles connections, uses anycast or a global load balancer with stable addresses for fast failover, sets expectations for the long tail, and runs failover drills.

### N15 — The DNS provider is down and so are you

**Scenario.** Your authoritative DNS provider suffered a two-hour outage. Your infrastructure was healthy but unreachable for new resolutions. Records had 60 s TTLs "for agility". Internal service discovery also used the same provider's zones.

**Ask.** Design DNS so that a provider outage is survivable.

**Follow-ups**
1. What determines how long clients keep working during an authoritative outage?
2. How does a multi-provider setup work, and what makes it hard?
3. How does the TTL choice trade agility against resilience?
4. What should internal discovery depend on?
5. What else at the edge is a single-provider dependency?

**Senior answer:** adds a secondary DNS provider.
**Staff answer:** runs multi-provider authoritative DNS with synchronised zones (and deals with provider-specific record types), chooses TTLs per record class, separates internal from external DNS, and lists the same risk for CDN, certificates and registrars.

### N16 — Intermittent five-second delays inside Kubernetes

**Scenario.** Services in a Kubernetes cluster see occasional requests that take exactly 5 s longer than normal. CoreDNS CPU is high; query volume is five times what the request rate suggests; many answers are `NXDOMAIN`. Calls to external hostnames are the worst affected.

**Ask.** Explain the lookup amplification and the five-second stalls, and fix them.

**Follow-ups**
1. What do the `ndots` setting and search domains do to a lookup?
2. Where does a delay of exactly five seconds come from?
3. What does a node-local DNS cache change?
4. What can applications do?
5. How do you scale and monitor cluster DNS?

**Senior answer:** uses fully qualified names, lowers `ndots`, adds node-local caching.
**Staff answer:** explains search-path expansion, the UDP conntrack race and resolver timeout, deploys node-local caches, tunes resolver options, autoscales DNS and alerts on latency and error rate.

### N17 — Evacuating a region overloaded the others

**Scenario.** Traffic is split across three regions by latency-based routing. One region degraded; operators shifted its traffic away. The nearest region received all of it, exceeded capacity and degraded as well; the routing policy then shifted that traffic to the third.

**Ask.** Explain the cascade and design global traffic management.

**Follow-ups**
1. Compare latency-based, geographic, weighted and anycast routing.
2. How much capacity must each region hold?
3. How do you shift traffic gradually and stop a cascade?
4. What about data: where are writes going after the shift?
5. What do data-residency rules do to the plan?

**Senior answer:** shifts gradually with weighted routing and keeps headroom.
**Staff answer:** plans capacity for N−1 regions, uses load-aware routing with per-region admission limits so a full region sheds instead of failing, aligns traffic shifts with data-tier failover, and encodes residency constraints.

### N18 — A DNS-based cutover you cannot roll back quickly

**Scenario.** A migration moves an API from an old data centre to the cloud by changing a DNS record with a 24-hour TTL. After the switch, a bug appears in the new environment. Rolling back the record will take up to a day to propagate, and during the transition both environments receive writes.

**Ask.** Plan a cutover that can be reversed in minutes.

**Follow-ups**
1. How do you prepare TTLs before the change?
2. What are weighted records and how would you use them?
3. How do you handle both environments receiving traffic?
4. What is negative caching, and how can it bite during migrations?
5. What alternatives avoid DNS as the switching mechanism?

**Senior answer:** lowers the TTL beforehand and shifts gradually with weights.
**Staff answer:** pre-lowers TTLs and verifies, shifts by percentage with a proxy in front of both environments so the switch is not client-cached, keeps data consistent with one write path, and defines rollback criteria in advance.

---

## TLS and connection-level failures

### N19 — The certificate expired at 00:00

**Scenario.** An internal certificate authority's intermediate certificate expired. Service-to-service mutual TLS failed across the platform; the tool used to issue new certificates also depended on that chain. Six months earlier a public certificate rotation broke a mobile app that pinned the old key.

**Ask.** Run the recovery and design certificate lifecycle management.

**Follow-ups**
1. How do you recover when the issuing path itself is broken?
2. What should be monitored, and at what thresholds?
3. Why do short-lived, automatically rotated certificates make this safer?
4. What are the trade-offs of certificate pinning?
5. How do you rotate a root or intermediate without an outage?

**Senior answer:** automates renewal and alerts on expiry.
**Staff answer:** inventories every certificate and chain, automates issuance with short lifetimes, monitors by observing served certificates, plans CA rotation with overlapping trust, and keeps a break-glass path.

### N20 — HTTP/2 connections that stall, reset and hang

**Scenario.** After enabling HTTP/2 between services: on a lossy cross-region link, p99 is worse than with HTTP/1.1; at peak, requests queue in the client although the server is idle; clients see `GOAWAY` errors during deploys; and connections through a NAT hang for 15 minutes before failing.

**Ask.** Explain each from the protocol and transport.

**Follow-ups**
1. What is head-of-line blocking at the TCP layer?
2. What limits concurrent streams, and what does a client do at the limit?
3. How should clients handle `GOAWAY`?
4. Why do idle connections die silently, and how do keep-alives help or hurt?
5. Where does HTTP/3 change the picture?

**Senior answer:** tunes max concurrent streams and keep-alive pings.
**Staff answer:** explains TCP loss recovery stalling all streams, uses multiple connections where needed, handles graceful `GOAWAY` with retries of unprocessed streams, sets keep-alive below middlebox idle timeouts within server policy, and sets TCP user timeouts.

---

## Circuit breakers, bulkheads and load shedding

### N21 — One slow dependency took down the whole product

**Scenario.** A recommendations service slowed from 50 ms to 20 s. The product page calls it synchronously with no timeout. Within two minutes all 200 request threads of the product service were waiting on recommendations; checkout, which shares the service, failed too. Then the services calling the product service ran out of threads.

**Ask.** Explain the cascade and put in the controls that stop it.

**Follow-ups**
1. Why is slowness more dangerous than failure?
2. What does each control do: timeout, bulkhead, circuit breaker?
3. How do you set the timeout value?
4. How do you isolate critical flows from optional ones?
5. How would you have discovered this before production?

**Senior answer:** adds timeouts, a circuit breaker and a fallback.
**Staff answer:** explains resource exhaustion propagation, sizes timeouts from percentiles and caller deadlines, isolates by criticality with separate pools and limits, and verifies with dependency fault-injection as a release gate.

### N22 — The circuit breaker that made the outage bigger

**Scenario.** A downstream service has ten shards; one is failing. Callers use a single circuit breaker for the whole dependency with a 10% failure threshold. The breaker opens and blocks traffic to nine healthy shards. When it half-opens, every instance probes at the same moment; when it closes, the full load returns at once and the dependency fails again.

**Ask.** Fix the breaker's granularity and recovery behaviour.

**Follow-ups**
1. At what granularity should breakers operate?
2. How does a breaker differ from load-balancer outlier ejection, and when do you need each?
3. How do you avoid synchronised probing and recovery spikes?
4. What should count as a failure?
5. How do you observe breaker behaviour across a fleet?

**Senior answer:** uses a breaker per shard or host and tunes thresholds.
**Staff answer:** aligns breaker scope with failure domains, prefers per-host ejection plus per-dependency budgets, ramps traffic after recovery, classifies errors, and exposes breaker state as a first-class signal.

### N23 — At twice capacity, successful throughput fell to zero

**Scenario.** A service handles 5,000 req/s. During an event it received 10,000 req/s. Instead of serving 5,000 and rejecting 5,000, it completed almost none: requests queued for 8 s, clients timed out at 3 s, and the service kept processing requests whose callers had gone.

**Ask.** Explain goodput collapse and design load shedding.

**Follow-ups**
1. Why does a first-in-first-out queue make overload worse?
2. Where should requests be rejected, and how cheaply?
3. What do deadline-aware processing, LIFO and CoDel-style queue management do?
4. How do you decide which requests to shed?
5. How do you test that shedding works?

**Senior answer:** bounds the queue and rejects with 503 when full.
**Staff answer:** rejects early and cheaply, drops work whose deadline has passed, uses queue-time-based shedding, prioritises by criticality and tenant, and proves the overload curve stays flat in load tests.

### N24 — The fallback that had never run

**Scenario.** When the personalisation service failed, the fallback read "default recommendations" from the database. The fallback path had not been exercised for a year; it issued an unindexed query, and 100% of traffic taking the fallback overloaded the database, which took down checkout.

**Ask.** Define what makes a fallback safe and how to keep it that way.

**Follow-ups**
1. What are the properties of a good fallback?
2. Why are fallbacks that hit a different dependency risky?
3. How do you keep rarely used code paths working?
4. How do you classify dependencies as critical or optional?
5. When is failing fast better than falling back?

**Senior answer:** uses static or cached fallbacks and tests them.
**Staff answer:** prefers fallbacks that are cheaper than the primary and do not shift load, exercises them continuously, sizes fallback capacity, documents criticality per dependency, and chooses fail-fast where a degraded answer is harmful.

### N25 — Static concurrency limits that are always wrong

**Scenario.** Each service has hand-tuned limits: thread pools, connection pools, bulkhead sizes. After a dependency got faster, the limits throttled good traffic; after another got slower, they were too high to protect anything. There are 2,000 such numbers across the fleet and nobody maintains them.

**Ask.** Explain adaptive concurrency limiting and where you would use it.

**Follow-ups**
1. What signal tells a service it is overloaded?
2. How do AIMD and gradient-based limiters work?
3. What goes wrong with latency-based control?
4. Server-side or client-side limits?
5. How do you roll this out safely?

**Senior answer:** knows adaptive limiters adjust based on latency.
**Staff answer:** explains the TCP-congestion-control analogy, the need for a no-load latency baseline and its drift problem, combines adaptive limits with priorities, starts in observe mode and keeps static caps as a backstop.

---

## Timeouts and retries

### N26 — Three layers, three retries each

**Scenario.** A mobile client retries three times; the gateway retries three times; the service retries its database call three times. The database had a 30 s brownout. Load on it rose to many times normal and it took 25 minutes to recover after the original cause was gone.

**Ask.** Quantify the amplification and design a retry policy for the whole call chain.

**Follow-ups**
1. What is the worst-case multiplication factor here?
2. At which layer should retries happen?
3. What is a retry budget, and how is it implemented?
4. How do callers learn that they should not retry?
5. How do retries interact with circuit breakers and timeouts?

**Senior answer:** retries at one layer with exponential back-off and jitter.
**Staff answer:** computes the multiplicative effect, limits retries to a fraction of traffic with token-bucket budgets, propagates "do not retry" signals, and makes the policy a platform default rather than a per-team choice.

### N27 — The caller gave up at one second; the callee worked for five

**Scenario.** Service A calls B with a 1 s timeout. B calls C with a 5 s timeout, and C queries a database with no timeout. Under slowness, A returns errors at 1 s while B and C continue, holding threads and connections for work nobody is waiting for. Several HTTP clients in the codebase have library-default (infinite) timeouts.

**Ask.** Design timeouts and deadline propagation across the chain.

**Follow-ups**
1. Which timeouts exist on a client call?
2. How should timeouts relate along a call chain?
3. How is a deadline propagated, and what does each hop do with it?
4. How do you cancel work in progress?
5. How do you find and fix missing timeouts fleet-wide?

**Senior answer:** sets timeouts decreasing down the chain.
**Staff answer:** propagates an absolute deadline, has each hop check remaining budget before starting work and pass it on to the database, cancels on caller disconnect, and enforces sane defaults in shared client libraries.

### N28 — Recovery waves every thirty seconds

**Scenario.** After a 2-minute outage of an auth service, it could not come back: load arrived in synchronised spikes at 1 s, 2 s, 4 s, 8 s intervals as 50,000 clients retried with identical exponential back-off. Each spike knocked it over again.

**Ask.** Explain the synchronisation and fix both client and server behaviour.

**Follow-ups**
1. Why does exponential back-off alone not help?
2. Compare full jitter, equal jitter and decorrelated jitter.
3. What can the server do when it cannot change the clients?
4. What other things synchronise clients (cron, TTLs, token expiry)?
5. How do you bring a service back under a backlog of demand?

**Senior answer:** adds jitter to the back-off.
**Staff answer:** explains correlated retry timing, uses full jitter with caps, adds server-side admission control and gradual ramp, and hunts other sources of synchronisation such as aligned expiries.

### N29 — The request timed out. Did the payment happen?

**Scenario.** A client calls `POST /transfers`, gets a timeout after 3 s and retries. Some transfers are executed twice; in other cases the client gave up and the transfer did happen. The gateway also retries on 502, 503 and 504 for all methods.

**Ask.** Define which failures are safe to retry and how to make the rest safe.

**Follow-ups**
1. Which failures are ambiguous, and why can the client not tell?
2. Which HTTP methods and status codes are safe to retry by default?
3. What must the server provide so a retry is safe?
4. How should the client resolve an unknown outcome?
5. What should intermediaries be allowed to retry?

**Senior answer:** retries only idempotent requests and uses idempotency keys.
**Staff answer:** distinguishes "not sent", "rejected" and "unknown" outcomes, restricts automatic retries to provably safe cases, provides idempotency keys and a status query, and constrains gateway retries to connection failures before any bytes were sent. See also S36.

### N30 — A page that fans out to a hundred backends

**Scenario.** A search request fans out to 100 leaf servers. Each leaf has a p99 of 100 ms and a median of 5 ms, yet 60% of user requests take more than 100 ms. Adding leaves makes it worse.

**Ask.** Explain the arithmetic of tail latency under fan-out and the techniques that tame it.

**Follow-ups**
1. Compute the probability that at least one leaf is slow.
2. What are hedged and tied requests, and what do they cost?
3. When is returning a partial result acceptable?
4. What causes leaf tail latency in the first place?
5. How do you set latency objectives for leaves given a root objective?

**Senior answer:** uses hedging and timeouts with partial results.
**Staff answer:** derives the tail amplification, applies budgeted hedging and good-enough results, attacks leaf variability (GC, queueing, background work), and allocates latency budgets top-down. See also J12, J13.

### N31 — A buggy app version is attacking you

**Scenario.** Version 3.2 of your mobile app retries failed requests immediately and without limit. A brief backend error turned 2 million devices into a retry flood. You cannot force users to update, and app-store review takes days.

**Ask.** Protect the backend now and design client behaviour you can control remotely.

**Follow-ups**
1. What can you do at the edge today?
2. Which response signals do well-behaved clients honour?
3. What should be remotely configurable in a client?
4. How do you identify and isolate one bad client version?
5. What release practices reduce the chance of shipping this?

**Senior answer:** rate-limits by client version and returns `Retry-After`.
**Staff answer:** sheds by version at the edge cheaply, builds server-driven back-off and kill switches into clients, enforces minimum versions, and adds client retry behaviour to release testing.

---

## Rate limiting

### N32 — A limit of 100 per minute that allows 200

**Scenario.** An API enforces 100 requests per minute per key using a counter that resets on the minute. A customer sends 100 requests at 12:00:59 and 100 at 12:01:00. Another customer complains that a burst of 20 requests in one second is rejected by a different endpoint that uses a strict leaky bucket.

**Ask.** Compare the algorithms and choose per use case.

**Follow-ups**
1. What are the properties of fixed window, sliding log, sliding window counter, token bucket and leaky bucket?
2. Which allow bursts, and how is burst size controlled?
3. What are the memory and computation costs of each?
4. What should the response tell the client?
5. How do you choose limits in the first place?

**Senior answer:** uses token bucket or sliding window counters.
**Staff answer:** maps algorithms to goals (protect capacity versus enforce quota), sets burst and sustained rates separately, returns standard headers, and derives limits from capacity and fairness. See also `10-solution-rate-limiter.md`.

### N33 — The rate limiter's Redis is slow, so every request is slow

**Scenario.** A distributed rate limiter does a Redis round trip per request across 400 gateway nodes at 80,000 req/s. Redis latency rose to 50 ms; so did every API call. When Redis failed, the limiter rejected everything. In two regions, a customer gets twice their limit.

**Ask.** Design a distributed limiter that is fast, safe on failure and globally consistent enough.

**Follow-ups**
1. How do you make the check-and-increment atomic?
2. How do you avoid a network call per request?
3. Fail open or fail closed?
4. How do you handle multi-region limits?
5. How much accuracy is needed?

**Senior answer:** uses Lua scripts for atomicity and fails open with a timeout.
**Staff answer:** uses local token buckets replenished in batches from a central store, bounds error explicitly, fails open with a local fallback limit, splits or gossips quotas across regions, and keeps a separate hard overload protection that does not depend on the store.

### N34 — One tenant used the whole platform's capacity

**Scenario.** A multi-tenant API has a global limit of 50,000 req/s and per-key limits of 1,000 req/s. One customer created 60 keys and ran a backfill. Small customers saw 429s and timeouts. Also, one expensive endpoint (report generation) costs 500 times a simple read but counts as one request.

**Ask.** Design fair multi-tenant limiting.

**Follow-ups**
1. What is the right identity to limit on?
2. How do you build hierarchical limits?
3. How do you account for request cost?
4. Rate limit versus quota versus concurrency limit: when is each right?
5. How do you provide isolation beyond limits?

**Senior answer:** limits per tenant rather than per key and weights expensive endpoints.
**Staff answer:** limits by account hierarchy, uses cost-based tokens and concurrency limits for heavy operations, reserves capacity per tier, applies fair queuing, and offers isolation for large tenants.

### N35 — 400,000 requests per second from 80,000 addresses

**Scenario.** A botnet sends valid-looking HTTPS requests to your login and search endpoints: 400,000 req/s from 80,000 residential IP addresses, each staying under your per-IP limit. Your origin handles 30,000 req/s. TLS handshakes alone are saturating the load balancers.

**Ask.** Describe the defence in layers.

**Follow-ups**
1. Why do per-IP limits fail?
2. What is absorbed at the network edge versus the application?
3. How do you tell bots from users?
4. How do you protect login specifically against credential stuffing?
5. What do you do while under attack to keep real users working?

**Senior answer:** puts a CDN/WAF in front and adds challenges.
**Staff answer:** absorbs volume at a provider edge, hides the origin, uses behavioural and fingerprint signals with progressive challenges, protects login with breached-password checks and per-account limits, and prioritises authenticated traffic during the attack.

---

## Backpressure, queueing and metastable failures

### N36 — The trigger is gone but the outage continues

**Scenario.** A cache node restart caused a brief rise in database load. Latency rose, clients timed out and retried, which added load, which lengthened latency. The cache recovered in two minutes; the system stayed down for 50, at normal incoming traffic, until operators blocked 80% of requests for five minutes.

**Ask.** Explain why the system did not recover on its own and how to design against it.

**Follow-ups**
1. What defines a metastable failure?
2. What are common sustaining feedback loops?
3. Why did shedding load fix it?
4. How do you find these loops before an incident?
5. What design properties make a system return to a healthy state by itself?

**Senior answer:** recognises a retry storm and adds back-off.
**Staff answer:** distinguishes trigger from sustaining loop, weakens loops (retry budgets, bounded queues, cache-miss protection), keeps the system below the vulnerable load region, and builds a practised load-shedding lever for recovery.

### N37 — The cache restarted cold and the database followed it down

**Scenario.** A Redis cluster serving a 98% hit rate was upgraded by restarting all nodes within ten minutes. The database, sized for 2% of read traffic, received 100% and failed. Bringing the cache back did not help because the database was too slow to fill it.

**Ask.** Explain the dependency and design safe cache operations.

**Follow-ups**
1. What is the true capacity requirement of the database?
2. How do you restart or resize a cache safely?
3. How do you warm a cold cache?
4. What protects the database on mass misses?
5. How does consistent hashing limit the damage?

**Senior answer:** restarts nodes one at a time and warms the cache.
**Staff answer:** treats the cache as a capacity dependency, limits miss-driven load with concurrency caps and request coalescing, warms via replication or shadow traffic, and rehearses cold starts. See also S12.

### N38 — The queue is six hours behind

**Scenario.** An order-events pipeline normally has seconds of lag. A slow consumer release let the queue grow to 40 million messages, six hours of lag. Downstream systems now act on stale events; some messages are no longer relevant; scaling consumers tenfold overloaded the database they write to.

**Ask.** Decide how to recover and how to design queues with backpressure.

**Follow-ups**
1. Why is an unbounded queue a liability?
2. What are the options when producers outpace consumers?
3. How do you drain a backlog without harming live traffic?
4. When should old messages be dropped or processed newest-first?
5. What should be alerted on?

**Senior answer:** scales consumers carefully and adds lag alerts.
**Staff answer:** bounds queues by time, defines per-stream policy (block, drop, sample, spill), separates backlog drain from live processing with rate caps tied to downstream capacity, uses TTLs and prioritises fresh data, and alerts on lag age.

### N39 — "We are only at 70% CPU"

**Scenario.** A service's p99 latency rises from 40 ms at 50% utilisation to 400 ms at 80% and to seconds at 90%, although "there is still headroom". A proposal splits one pool of 64 servers into eight pools of eight for "isolation"; tail latency gets worse.

**Ask.** Explain latency versus utilisation and the effect of pooling, and derive a capacity policy.

**Follow-ups**
1. Why does latency grow non-linearly with utilisation?
2. What role does variability play?
3. Why does splitting a pool hurt, and when is it still right?
4. How should the autoscaling target be chosen?
5. How do you measure real utilisation for a multi-threaded service?

**Senior answer:** knows queueing delay grows sharply near saturation and keeps headroom.
**Staff answer:** uses queueing intuition (wait proportional to ρ/(1−ρ), scaled by variance), explains economies of scale in pooled servers, sets targets from latency objectives and failure headroom, and measures saturation with queue time rather than CPU alone.

### N40 — Starting everything from zero

**Scenario.** A data-centre power event took down the entire platform. On restart: services crash because their dependencies are not up; the config and secrets systems depend on the database, which needs secrets to start; caches are cold; 4 million clients reconnect at once; and the deployment system needs the container registry, which needs the platform.

**Ask.** Plan a cold start, and say what you would change so the next one is uneventful.

**Follow-ups**
1. How do you find circular dependencies before the event?
2. In what order do things start, and how is that encoded?
3. How do you admit traffic during recovery?
4. Which tools must work when nothing else does?
5. How do you practise this?

**Senior answer:** documents a start order and ramps traffic gradually.
**Staff answer:** maps and breaks dependency cycles, makes services tolerate missing dependencies at start, keeps break-glass tooling independent of the platform, ramps load with admission control, and rehearses in game days.
