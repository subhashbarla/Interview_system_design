# 17 — Problem: Webhook Delivery Platform (GitHub)

**Self-test sheet. No answers here.** Reference guide: `17-solution-webhook-delivery-platform.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** outbound HTTP pool starvation from slow endpoints, head-of-line blocking behind a dead destination, a database-backed retry queue under churn (`SKIP LOCKED`, bloat, unfair claims), delivery-log growth and partitioning.
**Patterns under test:** Bulkhead (per destination), Circuit Breaker, Retry with backoff.

Topic 02 looked at webhooks from the sender's side of one payment product. Here the delivery platform **is** the product: millions of customer-controlled endpoints, most healthy, some slow, some dead, some hostile.

---

## 1. Business and scale context

### Problem statement

You own the **Webhook Delivery Platform**. Product teams publish domain events (push, pull request, issue, release, check run). Customers register webhooks: a URL, a secret, and a set of event types, scoped to a repository, an organisation, or an app installation. For every event you find the matching webhooks and deliver an HTTP POST, signed with the webhook's secret, to each URL. You retry failures, record every attempt so customers can inspect and redeliver, and you must do all of this while the endpoints on the other side are entirely outside your control.

```
event -> match subscriptions -> one delivery per webhook -> POST -> 2xx? done : retry later
                                                              |
                                                              +--> delivery log (every attempt)
```

### Scale

| Metric | Value |
|---|---|
| Registered webhooks | 60 million |
| Source events per day | 500 million (average 5,800/s, peak 20,000/s) |
| Average fan-out | 3 webhooks per event |
| Deliveries per day | 1.5 billion (average 17,400/s, peak 60,000/s) |
| Payload size | average 8 KB, hard cap 25 MB |
| Endpoint timeout promised to customers | 10 seconds |
| Healthy endpoint latency | mean 200 ms |
| Attempts that fail or time out | about 3% |
| Retry policy | up to 8 attempts over roughly 15 hours |
| Peak egress | 60,000/s x 8 KB = 480 MB/s, about 3.8 Gbit/s |
| In-flight requests at peak | 60,000/s x about 0.5 s = about 30,000 concurrent |
| Delivery log, per day | 1.6 billion attempts x 500 B = 800 GB/day |
| Delivery log, 30-day retention | 24 TB before replication |
| Delivery log if kept 5 years | 800 GB x 1,825 = about 1.5 PB (which is why you will not) |
| Payload store, 30 days | 500M events x 8 KB x 30 = 120 TB before compression |

### Functional requirements

1. Match each event to its webhooks and deliver a signed POST to each.
2. At-least-once delivery, with a stable delivery id across retries so receivers can deduplicate.
3. Retry failed deliveries with backoff; stop after the attempt budget or expiry.
4. Record every attempt (request headers, status, duration, truncated response) and expose "recent deliveries" per webhook for 30 days.
5. Manual redelivery of any logged delivery.
6. Automatically disable webhooks that have failed continuously for days, and tell the owner.

### Non-functional requirements

1. Time from event to first attempt: p50 under 1 second, p99 under 10 seconds, for healthy destinations.
2. **Isolation:** no destination, however slow, dead, or popular, may measurably delay deliveries to other destinations.
3. No accepted event may be lost before all of its deliveries have reached a terminal state.
4. Availability 99.95% for delivery; the delivery log may lag.
5. The platform must not be usable to reach internal networks or to amplify attacks on third parties.

---

## 2. Architecture and scale pressure tests

**A1. Decomposition.** Sketch the path from "event published" to "POST sent". Where does fan-out happen, and is a delivery materialised before or after it? A 2 MB push payload matches 40 webhooks: how many times is the payload stored and moved?

**A2. Partition key.** Deliveries flow through Kafka to dispatch workers. Compare keying by `event_id`, by `hook_id`, by destination host, and round-robin (no key). For each: what ordering do you get, what skew, and what happens when one destination dies?

**A3. Lanes.** "Isolate slow destinations" is easy to say. Design the lanes (fast, slow, quarantine or whatever you choose): how is a destination classified, by whom, how quickly, and how do you stop it flapping between lanes? What does the first slow request cost you before classification catches up?

**A4. Single points of failure.** Walk the path and name every component whose failure stops deliveries or loses them. Customers allowlist your egress IP ranges on their firewalls: what does that constraint do to your network design, and what breaks first when one destination receives 3,000 requests per second from you?

**A5. Delivery semantics and consistency.** What exactly do you promise: at-least-once, ordering, latency? A customer deletes a webhook, or rotates its secret, while 200 of its deliveries are queued and 5,000 are waiting for retry. What should happen to each, and how stale may the dispatcher's view of the webhook be?

**A6. Latency versus throughput.** At 60,000 deliveries per second: what do connection reuse, TLS handshakes, payload size, and consumer batch size each do to cost and latency? You cannot keep connections open to 60 million hosts — so which ones?

**A7. [Staff] A shared destination goes down.** A CI vendor's ingest endpoint receives 5% of all your deliveries, on behalf of 400,000 webhooks. It is hard down for two hours, then comes back at half capacity.
- How many deliveries are waiting when it returns, and where are they?
- What happens in the first minute after it returns if you do nothing special?
- Design the drain: rate, fairness between that vendor's backlog and everyone else, ordering, and what customers see.
- When do you give up on a delivery, and who decides?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Outbound pool starvation.** Each dispatcher pod has 400 worker threads and an Apache HttpClient pool with `maxConnTotal=400`. Someone set `maxConnPerRoute=400` as well, "so big destinations are not throttled". Healthy mean latency is 200 ms. The CI vendor from A7 (5% of traffic) stops answering: connections open, no response.
- Compute healthy throughput per pod, throughput after the vendor hangs, and the share of threads stuck on that one destination.
- Kafka lag is rising on every partition, including ones with no deliveries for that vendor. Why?
- Would the library's default per-route limit have saved you? Now consider a different day: no single bad destination, just the normal 3% of attempts going to thousands of distinct dead hosts. What fraction of your capacity do they consume, and why does a per-destination limit not help?
- Which metrics show this before lag does?

**J2. Timeouts.** "We have a 10-second timeout." List every distinct timeout an outbound HTTP call needs, and for each say what failure it covers. Then explain how each of these endpoints defeats a naive configuration:
- one that accepts the connection and sends one byte every 9 seconds;
- one that answers `200` with a 4 GB body;
- one whose DNS server takes 30 seconds to answer;
- one that answers `302` to another URL.

**J3. Bulkhead per destination.** Design the per-destination concurrency limit.
- What is "a destination": the webhook, the full URL, the host, the resolved IP, the owning account? Pick, and say what each choice gets wrong.
- There are 60 million webhooks. How do you hold limiter state without holding 60 million objects, and what subtle bug does evicting an idle limiter introduce?
- When the bulkhead is full, what happens to the delivery — wait, fail, or something else? Does it consume a retry attempt?

**J4. Circuit breaker.** Add a circuit breaker per destination.
- Which signals open it: errors, slow calls, both? Give concrete thresholds and justify the minimum sample size.
- While it is open, what happens to new deliveries for that destination?
- There are 200 dispatcher pods. Each has its own breaker instance. What is wrong with that, in numbers, and what do you do about it?
- The breaker half-opens, the probe succeeds, the breaker closes, and the destination immediately falls over again. Explain and fix.

**J5. Threading model.** At peak you have about 30,000 requests in flight, most of them waiting on a remote server.
- Compare a platform-thread pool, virtual threads, and a non-blocking client for this workload.
- If you choose virtual threads, what replaces the limit the thread pool used to give you? Name every resource that is now the real ceiling.
- What is the correct response when the pod-level in-flight limit is reached: block the Kafka poll thread, pause the consumer, or drop?

**J6. Retry with backoff.**
- Give the schedule, the jitter, and the rule for which outcomes are retried (go through 2xx, 3xx, 400, 404, 408, 410, 429, 500, 503, connection refused, TLS failure, timeout).
- A timeout is not a failure. What is it, and what must be true of the request so that retrying is safe?
- A destination with 50,000 queued deliveries recovers. Under per-delivery exponential backoff, what does its traffic look like? What should back off: the delivery or the destination?

**J7. [Staff] The URL is attacker-controlled.** A customer registers `http://169.254.169.254/latest/meta-data/` as a webhook URL. Another registers a hostname that resolves to a public IP when you validate it and to `10.0.0.5` when you connect. A third registers a victim's website on 10,000 repositories.
- What must the dispatcher enforce, and at which layer, so that validation cannot be bypassed between check and use?
- How does the receiver know a request really came from you, and how do you rotate the secret without dropping deliveries?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Database-backed retry queue.** Failed deliveries wait in a PostgreSQL table until their next attempt. Twenty retry workers poll it.
- Give the schema, the index, and the claim query.
- What happens with plain `SELECT ... FOR UPDATE` and no `SKIP LOCKED`? With no locking at all?
- A worker claims a row and then spends up to 10 seconds on the HTTP call. Does it hold the transaction open? If not, what stops a second worker from taking the row, and what happens when the first worker dies mid-call?

**K2. The queue slows down by itself.** The retry table holds a steady 2 million rows, with about 500 inserts, 500 updates and 500 deletes per second. Over a week, claim latency creeps from 2 ms to 1.5 seconds, although the row count has not changed. Overnight it recovers after someone kills an analyst's 9-hour query on a replica with feedback enabled.
- Explain the mechanism precisely.
- Which statistics prove it?
- Give the design changes and the table-level settings that keep a high-churn queue table healthy.

**K3. Unfair claims.** After the outage in A7, the retry table contains 6 million rows for one vendor and 40,000 rows for everyone else. The claim query orders by `next_attempt_at`.
- What do the 20 workers spend their time doing?
- Redesign the queue so that claims are fair across destinations and a destination's backlog is paced as a unit. Show the SQL.

**K4. Delivery log partitioning.** Every attempt is logged: 1.6 billion rows a day, kept 30 days.
- The two read paths are "recent deliveries for webhook X" and "fetch delivery D for redelivery". Choose the store and the partitioning for them.
- Why is `DELETE FROM delivery_log WHERE created_at < now() - interval '30 days'` not a retention strategy?
- One webhook receives 5 million deliveries a day; most receive ten. What does that do to your partition design?
- If you had chosen PostgreSQL with time partitions: what must be true of the primary key, and how does a lookup by delivery id avoid scanning 30 partitions?

**K5. Head-of-line blocking.** Deliveries are keyed by `hook_id` across 256 partitions, and each dispatcher processes its partition in order, one record at a time, retrying in place "to preserve ordering". One webhook that receives 50 events per second points at an endpoint that now hangs until the 10-second timeout.
- What is the throughput of that partition now? How many other webhooks share it?
- How fast does lag grow, and what do the owners of the other webhooks observe?
- Why does adding consumers not help? Why does adding partitions only dilute the problem?

**K6. Ordering.** A customer complains that they received `pull_request.closed` before `pull_request.opened`.
- With retries in the system, can you guarantee per-webhook ordering at all? State exactly what guaranteeing it costs.
- Give three levels of ordering guarantee you could offer, the mechanism for each, and which one you make the default.
- What do you put in each request so that receivers can cope by themselves?

**K7. Retry tiers.** A colleague proposes dropping the database queue and using Kafka delay topics instead: `retry.1m`, `retry.5m`, `retry.15m`, `retry.1h`, and so on.
- Explain how a delay topic is consumed correctly, and the two classic ways to get it wrong.
- What does this design do well? List the operations it cannot do that a webhook platform needs.
- During the A7 outage, what do 6 million deliveries do in a tiered-topic design?
- **[Staff]** Decide: database queue, delay topics, or a hybrid. State the throughput at which your answer would change.

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Set a timeout and retry with exponential backoff"; one shared worker pool; retries in place on the consumer thread; cannot say what `SKIP LOCKED` changes; keeps the delivery log forever in one table |
| Senior | Correct starvation arithmetic; full timeout taxonomy including a total deadline and body cap; per-destination bulkhead and breaker with deferral instead of blocking; lease-based `SKIP LOCKED` claims; explains queue-table bloat; time-partitioned log with drop-based retention; never blocks a partition on a destination |
| Staff | All of the above plus: recognises the aggregate long tail of dead endpoints as the real capacity thief; shares destination health across pods; schedules retries per destination, not per delivery; fair two-level claims; designs the post-outage drain; states an honest ordering contract; treats the URL as hostile input and closes the check-to-use gap |
