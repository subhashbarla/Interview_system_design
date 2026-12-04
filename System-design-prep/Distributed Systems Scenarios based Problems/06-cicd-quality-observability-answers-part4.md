# 06 — Answers, Part 4: CI/CD, Code Quality & Observability (O31–O40)

Staff-level reference answers for `06-cicd-quality-observability-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## O31 — Instrumenting a new service from nothing

### The 60-second answer

I do not start from "what can we measure"; I start from the three ways this service can let someone down and instrument each as a view. View one is the HTTP API: rate, errors and duration per endpoint (the RED method). View two is the Kafka consumer: how old is the oldest unprocessed message, how many are processed, failed and dead-lettered. View three is each dependency as seen from this service: the same rate, errors and duration per provider and for the database, because a payment router's whole job is to choose between providers and it cannot choose well on data it does not have. Under those sit saturation signals for every bounded resource (request threads, the database connection pool, per-provider concurrency limits, consumer lag, CPU throttling), and next to them business outcomes: approval rate per provider, fail-over count, payments stuck in a non-terminal state. Every metric carries the same small set of bounded tags (`service`, `env`, `version`, plus `provider`, `operation`, `outcome`), never a payment or merchant identifier. The first dashboard is one screen laid out in those three views. The first alerts are few: two SLO burn-rate alerts on the API, one on message age, one on stuck payments, one on approval rate, and an outside-in synthetic check. Everything else is a dashboard, not a page.

### Mechanism from first principles

**Why three methods exist.** A request-driven service is characterised from the caller's side by three numbers, the RED method (Rate, Errors, Duration; Tom Wilkie). A resource (a pool, a queue, a CPU, a disk) is characterised by the USE method (Utilisation, Saturation, Errors; Brendan Gregg). Google's four golden signals (latency, traffic, errors, saturation) are the union: RED plus the one resource property that predicts trouble. RED tells you *that* users are hurting; USE tells you *which bounded thing* ran out. A service instrumented only with RED pages you with no lead; one instrumented only with USE pages you about resources that users never notice.

**Why saturation is the leading signal.** Every bounded resource is a queue. Utilisation is the fraction of the resource in use; saturation is the work waiting for it. Latency is flat while utilisation rises and bends sharply near the limit, because waiting time grows roughly as `1 / (1 − utilisation)`. The thing to measure is therefore the queue, not the usage: `hikaricp.connections.pending` rather than `hikaricp.connections.active`, executor queue depth rather than active threads, message age rather than CPU.

```
                         payment-router (one pod)
            +-----------------------------------------------------+
  HTTP ---->| Tomcat threads  [busy / max]      VIEW 1: API (RED) |
            |     |                                               |
            |     v                                               |
            | routing logic --> per-provider bulkhead [in use/max]|---> provider A
            |     |                 + circuit breaker state       |---> provider B   VIEW 3:
            |     |                                               |---> provider C   dependencies
            |     v                                               |                  (RED per target)
            | HikariCP pool   [active / max, PENDING, acquire ms] |---> database
            |     ^                                               |
  Kafka --->| listener threads [lag, MESSAGE AGE, DLT count]      |
            |                           VIEW 2: consumer          |
            +-----------------------------------------------------+
   Under all three: JVM (heap, GC pause), container (CPU throttling, memory vs limit)
   Beside all three: business outcomes (approved / declined / failed per provider, stuck payments)
```

**The measurement point matters.** A timer inside a controller starts after the request has been accepted, queued for a thread, and parsed, and stops before the response is written. It cannot see time in the accept queue or requests that never arrived (O28, O32). So the plan includes one measurement outside the process (load-balancer metrics and a synthetic probe) from day one.

**Cardinality arithmetic.** A metric is not one series; it is one series per distinct combination of tag values. Assume the service runs 12 pods and state the assumption. For the provider timer: 3 providers × 4 operations (`authorise`, `capture`, `refund`, `void`) × 5 outcomes (`approved`, `declined`, `error`, `timeout`, `rejected_by_breaker`) = 60 combinations. As a Datadog distribution metric, aggregated without the pod tag, that is 60 series times the handful of aggregations stored. Add `currency` (say 10) and it is 600. Add `merchant_id` (50,000) and it is 30 million, and the invoice in O24 follows. The rule: a tag value set must be small, known in advance and not grow with traffic. Identifiers of unbounded sets (payment, merchant, user, request) belong in traces and logs, where one event carries them once.

**What Spring Boot gives without code.** With Actuator and Micrometer on the classpath: `http.server.requests` (timer tagged `method`, `uri` as the template not the raw path, `status`, `outcome`, `exception`), `hikaricp.connections.*` (`active`, `idle`, `pending`, `max`, `timeout`, and timers `acquire`, `usage`, `creation`), `executor.*` for Spring-managed executors, `jvm.*`, `process.*`, and, through Spring for Apache Kafka, the Kafka client metrics such as `kafka.consumer.fetch.manager.records.lag.max`. What it does not give: anything about providers as business entities, message age, or outcomes. Those are the custom part.

### Diagnosis

For a design question, "diagnosis" is finding out what needs measuring before writing any code. In order:

1. **List the promises.** For each interface, what does the caller expect? API: an answer within 800 ms, 99.9% of the time (to be agreed, O34). Consumer: an event is applied within 60 s. Those two sentences define the indicators; everything else supports them.
2. **List every bounded resource and its limit.** Read the configuration, do not guess.

```bash
# What is actually configured (Actuator), per pod
curl -s localhost:8080/actuator/configprops | jq '.. | objects | select(has("maximumPoolSize"))'
curl -s localhost:8080/actuator/metrics | jq -r '.names[]' | sort        # what exists today
curl -s 'localhost:8080/actuator/metrics/hikaricp.connections.pending'   # one meter with its tags
curl -s 'localhost:8080/actuator/metrics/http.server.requests?tag=uri:/v1/routes' | jq .
```

3. **Run a failure pre-mortem.** For each of the eight or ten plausible failures, ask "which graph moves, and which alert fires?" If the answer is "none", there is a gap.

| Failure | Graph that must move | Alert |
|---|---|---|
| Provider B times out | provider timer `outcome:timeout`, bulkhead in-use, API p99 | API latency burn rate; approval rate if fail-over is not working |
| Database pool exhausted | `hikaricp.connections.pending`, `hikaricp.connections.timeout` | API availability burn rate (pool metrics on the dashboard explain it) |
| Consumer stuck on a poison message | message age rises, processed rate zero, lag rises | message age |
| Consumer group rebalancing in a loop | rebalance count, processed rate saw-tooth | message age |
| All providers decline (bad credentials after rotation) | approval rate per provider | approval-rate monitor |
| Service gets no traffic (DNS, certificate, gateway) | request rate at load balancer; synthetic | synthetic check; volume monitor (O30, O32) |
| Payments accepted but never completed | stuck-payments gauge | stuck payments |

4. **Load-test and look at the dashboard.** In week three, run the service at 2× expected peak and break one provider. If the on-call engineer cannot name the broken provider from the first screen in under a minute, the dashboard is wrong. This is the only real test of an instrumentation plan.

### Fix

**Configuration (Spring Boot 3, DogStatsD to the Datadog Agent).** Property names below are the Spring Boot 3 forms; verify against your Boot version.

```yaml
management:
  metrics:
    tags:                          # common tags on every meter: unified service tagging
      service: payment-router
      env: ${DD_ENV:local}
      version: ${DD_VERSION:dev}
    distribution:
      percentiles-histogram:
        http.server.requests: true # ship a distribution, so percentiles aggregate across pods (O28)
  statsd:
    metrics:
      export:
        enabled: true
        flavor: datadog
        host: ${DD_AGENT_HOST:localhost}
        port: 8125
server:
  tomcat:
    mbeanregistry:
      enabled: true                # exposes tomcat.threads.busy / tomcat.threads.config.max
```

**Dependency view: one timer, bounded tags, outcome decided by the code, not by an exception class name.**

```java
@Component
public class ProviderMetrics {
    private final MeterRegistry registry;

    public ProviderMetrics(MeterRegistry registry) { this.registry = registry; }

    public <T> T record(String provider, String operation, Supplier<ProviderResult<T>> call) {
        Timer.Sample sample = Timer.start(registry);
        String outcome = "error";
        try {
            ProviderResult<T> result = call.get();
            outcome = result.approved() ? "approved" : "declined";   // a decline is a successful call
            return result.value();
        } catch (CallNotPermittedException e) {                      // Resilience4j: breaker open
            outcome = "rejected_by_breaker";
            throw e;
        } catch (ProviderTimeoutException e) {
            outcome = "timeout";
            throw e;
        } finally {
            sample.stop(Timer.builder("payment.provider.call")
                    .tag("provider", provider)        // 3 values
                    .tag("operation", operation)      // 4 values
                    .tag("outcome", outcome)          // 5 values
                    .publishPercentileHistogram()
                    .register(registry));             // register() returns the existing meter if present
        }
    }
}
```

**Consumer view: message age, which is what lag means to a user.** Lag in messages is not comparable across topics or times of day; age in seconds is.

```java
@KafkaListener(topics = "payment.events", groupId = "payment-router")
public void onEvent(ConsumerRecord<String, PaymentEvent> record) {
    long ageMs = Math.max(0, System.currentTimeMillis() - record.timestamp());
    registry.timer("payment.events.age", "topic", record.topic())
            .record(ageMs, TimeUnit.MILLISECONDS);                   // age at the moment processing starts
    String result = "ok";
    try {
        handler.apply(record.value());
    } catch (NonRetryableException e) {
        result = "dead_lettered";
        throw e;
    } finally {
        registry.counter("payment.events.processed", "topic", record.topic(), "result", result).increment();
    }
}
```

A stuck consumer records nothing, so `payment.events.age` goes silent exactly when it matters. Pair it with broker-side lag from the Datadog Agent's Kafka consumer check (`kafka.consumer_lag`, measured from the broker and therefore independent of this process).

**Business view and a cardinality guard.**

```java
@Bean
MeterFilter boundDeclineReasons() {      // beyond 30 distinct values, drop new series instead of exploding
    return MeterFilter.maximumAllowableTags("payment.routing.decision", "reason", 30, MeterFilter.deny());
}

// in the router
registry.counter("payment.routing.decision",
        "provider", chosen, "reason", reasonCode, "failover", Boolean.toString(wasFailover)).increment();

// stuck payments: computed from the database by a scheduled task, exposed as a gauge
Gauge.builder("payment.stuck.count", stuckCount, AtomicLong::get)
     .description("payments in PENDING for more than 10 minutes").register(registry);
```

**First dashboard (one screen, top to bottom).**

| Row | Widgets |
|---|---|
| Outcome | SLO status and budget remaining; approval rate per provider; stuck payments; routed volume by provider |
| API | request rate by endpoint; error ratio; latency distribution (p50, p95, p99) measured at the load balancer and in-process |
| Consumer | message age p99; processed/s by result; broker-side lag; dead-letter count |
| Dependencies | per provider: rate, timeout and error ratio, p99, breaker state, bulkhead in use; database: query p99, pool pending, acquire time |
| Runtime | Tomcat busy/max; GC pause; heap after GC; CPU throttling; pod restarts; deployment markers by `version` |

**Rollout over the four weeks.** Week 1: tags, export, automatic metrics, dashboard skeleton. Week 2: the provider, consumer and business meters, structured logs with trace identifiers (O26). Week 3: load test with fault injection, fix the dashboard, define SLOs. Week 4: alerts live but routed to a channel, not a pager, for the first week of real traffic; promote to paging once thresholds have been seen against production.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Automatic instrumentation only | Zero code; RED for HTTP and pools on day one | Nothing per provider as a business entity, no outcomes, no message age | Never sufficient alone for a service whose job is routing |
| Custom Micrometer meters (recommended) | Exact, cheap, unsampled counts with chosen tags | Code to maintain; each tag multiplies series | Anything you will alert on or put in an SLO |
| Trace-derived metrics from the APM agent | Per-resource RED with no code; drill to traces | Tag set is whatever the tracer emits; harder to add business outcome | Dependency latency views and exploration |
| Log-based metrics | Works on what is already logged | Costly at volume; parse failures become silent gaps | Rare events (dead-lettering, reconciliation mismatches) |
| DogStatsD via Agent vs direct Datadog registry | Agent adds host and container tags, buffers locally, no API key in the app | Needs the Agent reachable from the pod | Agent path by default; direct API only without an Agent |
| Histogram or distribution timers vs client-side percentiles | Percentiles that aggregate correctly across pods | More series per metric | Always for latency you will alert on (O28) |

### How the fix itself can fail

- **Cardinality creep.** Someone adds `merchant_id` "temporarily". Guard: `MeterFilter.maximumAllowableTags` on custom meter prefixes, a review rule for new tags, and a usage monitor on custom-metric counts per service (O24).
- **Unbounded `uri` tag.** A handler that is not mapped to a template (or a 404 scanner) produces one series per raw path. Spring replaces unmatched paths, but custom filters that tag raw paths do not. Check `http.server.requests` tag values in production in week one.
- **Metrics that vanish with the process.** A crashed or stuck pod emits nothing, and "no data" is read as healthy (O30). Guard: broker-side lag, load-balancer metrics and a synthetic probe, none of which depend on this process.
- **Declines counted as errors.** If a card decline increments the error counter, the SLO burns whenever customers have no money, and the alert is useless. The `outcome` tag separates provider failure from a legitimate negative answer.
- **Instrumentation on the hot path.** Building a `Timer` per call does a registry lookup; at a few hundred requests per second this is irrelevant, at tens of thousands cache the meters (see J23 for contention on counters).
- **Too many alerts on day one.** Fifteen alerts with guessed thresholds produce O29 within a month. Start with five and add one per incident that was missed.

### Follow-ups

**1.** RED (Rate, Errors, Duration) describes a request-driven component from its caller's point of view, and it applies three times here: the HTTP API, the consumer (messages per second, failures, processing time and age), and each outbound dependency. USE (Utilisation, Saturation, Errors) describes a resource: for each pool, queue and machine resource, how full it is, how much work waits, and how often it fails (connection timeouts, rejected executions). RED is what you alert on because it is what users feel. USE is what you look at next, because it names the constraint. What neither covers is correctness and business outcome: a router can be fast and error-free while sending every payment to the most expensive provider, or returning success for payments that never complete. That is why the plan has a third category.

**2.** In order of how often they bite a service like this: (a) the database connection pool: `hikaricp.connections.pending` above zero and the `hikaricp.connections.acquire` timer, which is the time requests spend waiting before any SQL runs (S08, S17); (b) per-provider concurrency: bulkhead in-use against its limit and circuit-breaker state, because one slow provider holds threads and connections for its full timeout; (c) request threads: `tomcat.threads.busy` against `tomcat.threads.config.max`; (d) consumer saturation: message age and lag growth rate, plus poll-to-poll interval approaching `max.poll.interval.ms` (S35); (e) container CPU throttling, which produces latency at low average utilisation (C23); (f) heap after garbage collection and pause time. I would not alert on any of these individually at first. They go on the dashboard, and the ones that turn out to precede incidents get ticket-level monitors.

**3.** Approval rate per provider and per payment method, because a provider that answers quickly with "declined" for everything looks healthy on RED. Fail-over count and the share of traffic per provider, because routing drift costs money (provider fees differ) before it causes errors. Payments stuck in a non-terminal state older than N minutes, which is the customer-visible form of "the consumer is behind" or "a callback was lost" (N29). Decline reasons by bounded code. Value routed per currency as a counter of minor units, to see financial impact during an incident. Each of these sits on the same dashboard as the technical metrics so that the first question in an incident, "are customers affected and how badly", is answered by a graph and not by support.

**4.** Three rules. First, every tag must have a bounded, enumerable value set that does not grow with traffic: `provider`, `operation`, `outcome`, `endpoint template`, `status class`. Second, the same tag keys with the same spelling on metrics, traces and logs (`service`, `env`, `version`), so a click moves between signals (O26). Third, choose tags by the questions you will ask during an incident: "which provider", "which version", "which availability zone". If nobody will ever group or filter by it, it is not a tag. High-cardinality dimensions (merchant, payment, user) go on spans and log events, where they cost per event rather than per series, and where you can still search and aggregate on demand.

**5.** Six, all tied to an objective: (1) API availability SLO, fast and slow burn-rate alerts (O35); (2) API latency SLO, the same; (3) message age p99 above the consumer objective for 10 minutes, with broker-side lag as the independent second source; (4) stuck payments above a small threshold for 15 minutes; (5) approval rate for all providers combined dropping well below the same time last week (O33), as a page, and per-provider drops as tickets since the router is supposed to route around one bad provider; (6) a synthetic test of the public endpoint from outside, which also covers the "no traffic, no errors" case (O30). Deliberately absent: CPU, memory, pool utilisation, individual provider error rates. Those are causes; they appear in the runbook linked from each alert.

### What a weak answer misses

- It lists metrics by technology (JVM, HTTP, Kafka) instead of by the promise each interface makes, and so has no basis for choosing alerts.
- It measures utilisation and omits the queues (pool pending, message age), which are the signals that move first.
- It treats a card decline as an error, or does not distinguish outcomes at all, making the error rate meaningless for a payment system.
- It tags by merchant or payment identifier, or does not mention cardinality.
- It has no measurement outside the process, so a dead or unreachable service looks quiet rather than broken.

Related: O24 (cardinality and cost), O26 (common tags), O28 (percentiles), O29 (alert volume), O30 (missing data), O34 and O35 (objectives and burn rates), S08, S17, S35, C23, N29.

---

## O32 — Everything is green and users cannot log in

### The 60-second answer

Every signal on that dashboard is measured inside or just in front of the services, and the failure is in front of all of them: the TLS handshake fails at the CDN, so no HTTP request is ever formed, nothing reaches the load balancer, and nothing is counted. The error rate is errors divided by requests that arrived; the requests that could not arrive are in neither number, which is why it still reads 0.1%. The only server-side trace of the outage is an absence: fewer successful logins from mobile than this time last week. So the immediate work is to confirm from outside (`openssl s_client` against the mobile API hostname), renew or re-attach the certificate at the CDN, and check every other hostname on the same certificate. The durable work is to measure where the user is: synthetic tests of each public hostname and of the login journey from several regions, certificate-expiry tests that warn 30 days ahead, real-user monitoring in the mobile app and browser, and monitors on expected business volume (successful logins per minute by platform) that alert on a drop. I would also treat the CDN, DNS and certificates as components with owners, inventory and monitors, not as plumbing.

### Mechanism from first principles

**Where a mobile login travels, and what each hop can record.**

```
 mobile app
   | 1. DNS lookup  api-m.example.com            <- DNS provider logs (not yours)
   | 2. TCP connect to CDN edge
   | 3. TLS handshake: edge presents certificate <- FAILS HERE: certificate expired
   |      client validates chain + dates            client aborts with a certificate error
   |      (no HTTP request is ever sent)            visible only to the client and, as a
   |                                                handshake failure, in CDN TLS logs if enabled
   v
 CDN edge ----(4. HTTP request)----> load balancer ----> gateway ----> auth service ----> database
              never happens          access log          metrics       http.server.requests
                                     empty for this      nothing       nothing
                                     hostname
```

HTTP status codes exist only after step 3 succeeds. An expired certificate is not a 5xx; it is no request at all. Server-side monitoring is conditional on arrival: it answers "of the requests we received, how many did we serve well?" It cannot answer "how many should we have received?"

**Why the error rate did not move.** Assume, and say it is an assumption, that login normally sees 600 requests per minute, 400 from mobile and 200 from web, with 0.1% errors. During the outage mobile sends nothing that arrives. The service sees 200 per minute with 0.2 errors: still 0.1%. The ratio is invariant to missing traffic by construction. What changed is the numerator of a different ratio: successful logins went from 600 to 200 per minute, a 67% drop, and mobile's went from 400 to 0. If web and mobile share a dashboard without a platform split, the total request graph shows a dip that looks like a quiet afternoon.

**Why only mobile.** Typical reasons: the mobile app uses a separate hostname (`api-m.`) with its own certificate or its own CDN distribution; the web path was renewed automatically and this one was uploaded by hand two years ago; or the mobile client pins a certificate or validates more strictly. The general lesson is that "the API" is several hostnames, each with its own certificate, DNS record and edge configuration, and each is a separate thing that can expire.

**Why renewals fail silently.** Automated renewal (ACME or a cloud certificate manager) depends on a validation record that someone may have deleted, and renewing a certificate is not the same as deploying it: an imported certificate attached to a CDN distribution is not replaced when a new one is issued elsewhere. The only reliable check is to connect to the public endpoint and read the certificate actually served (N19).

### Diagnosis

1. **Believe support, and split by platform.** Graph successful logins per minute by client platform against the same time last week. A step to zero for one platform with the others unchanged means the fault is on a path only that platform uses.

2. **Test from outside your network, against the exact hostname the app uses.**

```bash
# What certificate is actually served, and when does it expire?
openssl s_client -connect api-m.example.com:443 -servername api-m.example.com </dev/null 2>/dev/null \
  | openssl x509 -noout -subject -issuer -dates
# subject=CN = api-m.example.com
# notBefore=Nov 29 00:00:00 2025 GMT
# notAfter=Nov 29 23:59:59 2026 GMT        <- yesterday

curl -sS -o /dev/null -w '%{http_code} %{ssl_verify_result}\n' https://api-m.example.com/health
# curl: (60) SSL certificate problem: certificate has expired
```

Run it from more than one place (a laptop off the VPN, a cloud shell in another region). A CDN serves different edges, and a partially deployed certificate fails in some regions only.

3. **Compare layers.** CDN request count for the hostname against load-balancer request count against service request count. Here the CDN shows TLS handshake failures (if that log type is enabled) and near-zero HTTP requests; the layers behind show nothing unusual, only less.

4. **Check the blast radius.** List every public hostname and its certificate expiry. An expired certificate usually has siblings issued on the same day.

```bash
for h in api.example.com api-m.example.com auth.example.com static.example.com; do
  printf '%-24s ' "$h"
  openssl s_client -connect "$h:443" -servername "$h" </dev/null 2>/dev/null \
    | openssl x509 -noout -enddate
done
```

5. **Look at client-side telemetry if it exists.** Mobile crash and network-error reporting, or real-user monitoring, shows a spike of TLS errors for one hostname and names the app versions and networks affected.

### Fix

**Immediate.** Issue or re-attach a valid certificate on the CDN distribution, confirm with the `openssl` command above from two regions, then watch mobile logins return to the weekly baseline. If issuance is slow, a temporary mitigation is to point the hostname at a distribution that already has a valid certificate covering it. Tell support the time of recovery; mobile clients may cache the failure briefly and retry on next launch.

**Durable 1: probe the certificate and the journey from outside.** Datadog Synthetic Monitoring, defined as code so every new hostname gets the same checks.

```hcl
locals {
  public_hosts = ["api.example.com", "api-m.example.com", "auth.example.com"]
}

resource "datadog_synthetics_test" "tls_expiry" {
  for_each  = toset(local.public_hosts)
  name      = "TLS certificate valid for 30+ days: ${each.key}"
  type      = "api"
  subtype   = "ssl"
  status    = "live"
  locations = ["aws:us-east-1", "aws:eu-west-1", "aws:ap-southeast-1"]
  message   = "Certificate on ${each.key} expires within 30 days or is invalid. Runbook: <link>. @slack-edge-team"
  tags      = ["team:edge", "env:prod"]

  request_definition {
    host = each.key
    port = "443"
  }

  assertion {
    type     = "certificate"
    operator = "isInMoreThan"
    target   = 30          # days; a ticket at 30, a second test with target 7 pages
  }

  options_list {
    tick_every = 3600
  }
}

resource "datadog_synthetics_test" "mobile_login" {
  name      = "Journey: mobile API login"
  type      = "api"
  subtype   = "http"
  status    = "live"
  locations = ["aws:us-east-1", "aws:eu-west-1", "aws:ap-southeast-1"]
  message   = "Mobile login failing from outside. Check CDN, DNS, certificate, then auth service. @pagerduty-identity"
  tags      = ["team:identity", "env:prod", "journey:login"]

  request_definition {
    method = "POST"
    url    = "https://api-m.example.com/v1/sessions"
    body   = jsonencode({ username = "synthetic-probe", password = "{{ PROBE_PASSWORD }}" })
  }
  request_headers = { Content-Type = "application/json" }

  assertion {
    type     = "statusCode"
    operator = "is"
    target   = "200"
  }
  assertion {
    type     = "responseTime"
    operator = "lessThan"
    target   = 2000
  }

  options_list {
    tick_every          = 60
    min_location_failed = 2        # one bad probe location is not an outage
    min_failure_duration = 120
    retry {
      count    = 1
      interval = 300               # milliseconds
    }
  }
}
```

`{{ PROBE_PASSWORD }}` is a Datadog global variable marked secure; the probe account is a dedicated test identity with no privileges, excluded from business metrics by a tag.

**Durable 2: a monitor on what should have happened.** Successful logins by platform compared with the same period a week earlier. The ratio removes the daily and weekly cycle (O33).

```hcl
resource "datadog_monitor" "login_volume_drop" {
  name    = "Successful logins far below last week: {{platform.name}}"
  type    = "query alert"
  query   = "sum(last_15m):sum:auth.login.success{env:prod} by {platform}.as_count() / week_before(sum:auth.login.success{env:prod} by {platform}.as_count()) < 0.5"
  message = "Successful logins on {{platform.name}} are under 50% of the same time last week. Servers may look healthy: check the path in front of them (DNS, CDN, certificate, app release). @pagerduty-identity"

  monitor_thresholds {
    critical = 0.5
    warning  = 0.7
  }
  on_missing_data = "show_and_notify_no_data"   # zero logins must alert, not go quiet (O30)
  tags            = ["team:identity", "slo:login"]
}
```

Verify the `week_before()` form in a monitor query for your account; the equivalent built-in is a change alert comparing with one week ago.

**Durable 3: real-user monitoring (RUM).** Add the Datadog RUM SDK to the mobile apps and the web client. It reports from the device to Datadog's intake, not through your CDN, so it still reports when your hostname is unreachable. Track network errors by hostname, app version, country and carrier, and alert on the client-side error rate for calls to first-party hosts.

**Durable 4: ownership and inventory.** Every public hostname, certificate, DNS zone and CDN distribution is listed in code with an owning team; certificates are issued and attached by automation; an imported, hand-uploaded certificate is treated as a defect to remove.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Synthetic API tests from managed locations | Detects DNS, TLS, CDN and routing faults within a minute or two; works with zero real traffic | Tests a scripted path with a test account; a handful of networks, not your users' | Every public hostname and the top journeys; first thing to add |
| Synthetic browser or mobile application tests | Exercises the real client code and third-party scripts | Slower, more expensive per run, brittle when the user interface changes | Two or three revenue-critical journeys only |
| Real-user monitoring | Real devices, networks, versions; sizes the impact | Needs an SDK release and consent handling; data arrives only if users are active; sampling cost | Any consumer product; the only view of client-side failures |
| CDN and load-balancer logs and metrics | Sees requests the service never received; no client change | Still blind to failures before the edge (DNS, TLS handshake unless logged) | Always, as the server-side source of truth for SLOs (O34) |
| Business-volume monitors | Catches any cause, known or not, that stops the outcome | Needs a baseline; false alarms on holidays and campaigns; slower than a probe | For each journey that has steady volume |
| Certificate-expiry tests | Turns an outage into a ticket 30 days earlier | Only covers expiry and chain validity | Every certificate, without exception |

### How the fix itself can fail

- **The probe tests a different path.** A synthetic test against `api.example.com` passes while `api-m.example.com` is down. Guard: generate tests from the hostname inventory, and fail the build if a public DNS record has no test.
- **Probes whitelisted past the failing layer.** If synthetic traffic bypasses the web application firewall or bot rules by IP allow-list, it will not see a rule that blocks real users. Keep at least one probe on the ordinary path.
- **Synthetic traffic pollutes business metrics** or creates real side effects (accounts, orders). Use tagged test identities and exclude them from KPIs and SLO counts deliberately, not by accident.
- **Probe flakiness becomes paging noise.** One location with a network problem pages the team. Guard: `min_location_failed` of two or more, one fast retry, and a short minimum failure duration.
- **RUM blocked or sampled out.** Ad blockers and strict privacy settings drop browser RUM; a low session sample rate hides a problem confined to a small carrier. Treat RUM as a sizing tool and the probes as the detector.
- **Volume monitor trained on an abnormal week.** After a holiday or a campaign, "same time last week" is the wrong baseline, and the monitor either fires or is deaf for a week. Guard: compare against more than one prior week or use a floor as well as a ratio (O33).
- **Expiry alert routed to a team that no longer exists.** A 30-day warning that goes to an unread channel changes nothing. The expiry ticket needs an owner from the inventory and an escalation at 7 days that pages.

### Follow-ups

**1.** Service metrics and traces: measured after the request has been accepted by the process; cannot see accept-queue time, requests rejected by anything in front, or requests that never arrived. Gateway and load-balancer metrics: measured at the first hop you operate; see everything that completes a TLS handshake to them, including requests the service refused, but nothing lost at the CDN, DNS or the client's network. CDN logs: see what reached the edge, including cache hits your origin never sees; see TLS failures only if handshake logging exists and is enabled. Synthetic probes: see the whole external path, but only for scripted requests from a few networks. RUM: sees what real clients experienced, including failures before any server, but only for clients that run the SDK and can reach the telemetry intake. Support tickets and social media: complete coverage, 20 to 60 minutes late. A sound design has at least one signal from outside and one "expected volume" signal for each critical journey.

**2.** Synthetic tests add availability measured from outside, independent of real traffic and of your own telemetry pipeline: they work at 3 a.m. with no users, they catch DNS, TLS, CDN and routing faults, and they give a clean, binary signal that is easy to alert on. Their limit is that they check what you scripted, from clean networks. RUM adds the truth about actual users: which app versions, carriers, countries and devices fail, how long pages and calls really take including the last mile, and how many users were affected, which is what an incident report needs. Its limit is that it needs traffic and a working SDK, and is noisy. Used together: probes detect, RUM sizes and localises, server telemetry explains.

**3.** As dependencies with their own indicators. For each (CDN, DNS provider, identity provider, payment provider): an outside-in probe through it, its own metrics pulled into your monitoring where an integration exists (CDN error and cache ratios, DNS query failures), your side of the call instrumented per dependency (rate, errors, duration, O31), certificate and domain-registration expiry checks, and its status page subscribed into the incident channel as information, never as the primary detector, since status pages lag. For configuration at the edge (routing rules, firewall rules, certificates), keep it in version control and send change events to the monitoring timeline so a drop can be matched to a change (O33).

**4.** Emit a counter for each completed business event at the point of completion (`auth.login.success`, tagged by platform and region; `checkout.completed`), then alert on its level relative to expectation: a ratio to the same window one or more weeks earlier, or an anomaly monitor with weekly seasonality where volume is high enough to model. Split by the dimension along which partial outages occur (platform, region, payment method), because a total hides the loss of one segment. Treat missing data as an alert, since zero events may arrive as no data. Also watch funnel ratios (login attempts started on the client to logins succeeded on the server) where client telemetry exists, because the ratio isolates the step that broke.

**5.** By value and by path diversity, not by number of endpoints. Start from the journeys whose failure costs money or trust within minutes: log in, search or browse, pay, and whatever the product's core action is. For each, list the distinct paths (web, iOS, Android, partner API; each hostname; each region) and make sure every distinct combination of hostname, certificate and edge configuration is exercised by at least one probe. Then add probes for anything that broke undetected in a past incident. Keep the set small enough that every probe has an owner and a runbook: ten well-kept journeys beat two hundred that flake.

### What a weak answer misses

- It says "add synthetic checks" without explaining that an error rate is conditional on arrival and therefore blind by construction.
- It does not mention monitoring the absence of expected business events, which is the only server-side signal that catches unknown causes.
- It probes one hostname and assumes the others share its fate.
- It treats certificate renewal as done when the certificate is issued, not when the public endpoint serves it.
- It forgets that probes and RUM have blind spots of their own (bypassed layers, blocked SDKs, test paths that differ from real ones).

Related: N19 (certificate expiry), N14 and N15 (DNS), O28 (measurement point), O30 (missing data and absent traffic), O33 (seasonal baselines), O34 (where to measure an indicator).

---

## O33 — Static thresholds on a weekly cycle

### The 60-second answer

A fixed threshold encodes one expected value, and this signal has no single expected value: it has a different one for each hour of the week. So I split the signals by kind. For quality signals (error ratio, fraction of requests slower than a threshold) I alert on ratios against an objective, because a ratio divides the seasonality out: 0.5% errors is 0.5% at 3 a.m. and at noon. For volume signals (request rate, logins, orders), where the level itself is the question, I compare with the same hour in previous weeks, or use an anomaly monitor with weekly seasonality once there are at least three weeks of clean history, and I add an absolute floor for the catastrophic case. I page only when a volume anomaly coincides with something else (errors at the edge, a failing synthetic test), using a composite monitor, because volume alone drops for harmless reasons. For deploys, I do not mute. I fix what makes a deploy look like an incident (cold instances, readiness, per-pod alert groups), put deployment markers and the `version` tag on everything, and let canary analysis judge the new version against the old one running at the same time. Finally I measure each alert: how often it fired, how often it was actionable, and which incidents it missed.

### Mechanism from first principles

**Do the arithmetic on the scenario.** Assume weekday peak is 1,000 requests per second and the night trough is 200, the fivefold swing in the scenario, and that Sunday's daytime peak is 600. State the assumption.

```
 req/s
 1000 |        ****                 ****                               weekday peak
  800 |      **    **             **    **
  600 |     *        *           *        *            ....            Sunday peak
  400 |    *          *         *          *         ..    ..
  360 |- - - - - - - - - - - - - - - - - - - - - - -.- xx - .- - - -   Sunday with a 40% drop
  300 |===*============*=======*============*======.========.======    static "low traffic" threshold
  200 | **              *******              ******          ****     nightly trough
      +----------------------------------------------------------------
        Mon                  Tue        ...        Sun
```

A low-traffic threshold at 300 fires every night (200 < 300). Lowered to 150 so the nights are quiet, it cannot see Sunday falling from 600 to 360, which is still more than double the threshold. No single number separates "normal for now" from "abnormal for now", because the normal range at one hour overlaps the abnormal range at another. The same holds for latency if it is load-dependent: Monday 9 a.m. is slower than Sunday 4 a.m. for legitimate reasons, so a p99 threshold tight enough for Sunday fires every Monday morning.

**Three ways to remove seasonality.**

1. *Normalise by a quantity with the same seasonality.* Errors divided by requests; slow requests divided by requests; orders divided by sessions. Numerator and denominator rise and fall together, and the ratio is flat. This is why service level indicators are defined as ratios (O34).
2. *Compare with the same phase of the cycle.* Now divided by one week ago. This is a seasonal-naive forecast: it needs no training, anyone can read it, and its failure mode is obvious (last week was abnormal).
3. *Model the cycle.* Datadog's anomaly monitors fit a band of expected values from history and alert when the signal stays outside it. Three algorithms: `basic` (a lagging rolling quantile, no seasonality), `agile` (seasonal, adapts quickly to level shifts) and `robust` (seasonal, stable, treats slow level shifts as anomalies). Seasonality can be hourly, daily or weekly, and the documentation states that the seasonal algorithms need at least three times the seasonality period as history, so three weeks for weekly.

**Why alerts fire after every deploy.** A rolling deploy replaces warm instances with cold ones: an interpreted-then-compiled JVM (J35), empty caches, connection pools not yet filled, new instances receiving traffic before they are ready (S01, S03). Latency and errors genuinely rise for a minute or two. Three monitoring artefacts add to it: monitors grouped by pod or host see a brand-new group with a few seconds of unrepresentative data; a monitor on a counter sees the old pods' series stop (no data) and the new ones start; and anomaly bands treat the step as an anomaly. Part of this is a real, small regression in user experience that should be fixed, and part is measurement.

### Diagnosis

1. **Classify each noisy or deaf monitor by signal type.** For each: is it a ratio, a volume, or a resource level? Is the threshold absolute? Pull the monitor's history.

```bash
# Monitors with their state-change counts; noisy ones first (Datadog API v1, search endpoint)
curl -s -G "https://api.datadoghq.com/api/v1/monitor/search" \
  -H "DD-API-KEY: $DD_API_KEY" -H "DD-APPLICATION-KEY: $DD_APP_KEY" \
  --data-urlencode "query=tag:team:checkout status:(alert OR ok)" | jq '.monitors[] | {name, status, last_triggered_ts}'
```

2. **Plot alert times against hour of week.** If a monitor's firings cluster on Monday 08:00–10:00 or every night at 02:00, it is tracking the calendar, not faults.
3. **Plot alert times against deployment events.** Overlay the `version` tag or deployment markers. If most firings start within five minutes of a deploy and resolve within ten, the monitor is detecting deploys.
4. **Replay missed incidents.** Take the Sunday drop and ask, for each candidate method, whether it would have fired and when. A week-over-week ratio of 360/600 = 0.6 fires at a threshold of 0.7. An anomaly band of two or three deviations around 600 at Sunday noon fires too, provided the history contains ordinary Sundays.
5. **Check the history a model would train on.** Fewer than three weeks, a migration in the middle, a holiday, or an outage inside the training window all make the band wrong. Look at the band drawn on the graph before trusting it.

### Fix

**Immediate.** Replace the fixed latency and error thresholds with ratio conditions tied to the objective (burn rate, O35). That removes the Monday pages on the same day. Keep one absolute floor on traffic for the "nothing is arriving" case (O30).

**Volume: week-over-week ratio.** Simple, explainable, good down to moderate volume.

```hcl
resource "datadog_monitor" "checkout_volume_wow" {
  name  = "Checkout requests well below the same time last week"
  type  = "query alert"
  query = "sum(last_30m):sum:checkout.requests{env:prod}.as_count() / week_before(sum:checkout.requests{env:prod}.as_count()) < 0.7"
  message = "Volume is under 70% of the same 30 minutes last week. Check edge, DNS, upstream callers, recent deploys. Not a page on its own; see composite."

  monitor_thresholds {
    critical = 0.7
    warning  = 0.8
  }
  on_missing_data = "show_and_notify_no_data"
  tags            = ["team:checkout", "signal:volume"]
}
```

Verify `week_before()` in monitor queries for your account; a change alert with a one-week shift is the built-in equivalent.

**Volume: anomaly monitor with weekly seasonality.** For metrics with enough history and volume.

```hcl
resource "datadog_monitor" "checkout_volume_anomaly" {
  name  = "Checkout request rate outside its weekly pattern"
  type  = "query alert"
  query = "avg(last_4h):anomalies(sum:checkout.requests{env:prod}.as_rate(), 'robust', 3, direction='below', interval=60, alert_window='last_30m', count_default_zero='true', seasonality='weekly') >= 1"
  message = "Request rate has been below the expected band for 30 minutes."

  monitor_thresholds {
    critical          = 1
    critical_recovery = 0
  }
  monitor_threshold_windows {
    trigger_window  = "last_30m"
    recovery_window = "last_15m"
  }
  tags = ["team:checkout", "signal:volume"]
}
```

`direction='below'` because a drop is the concern here; a surge is a capacity question handled by saturation signals. `robust` because a slow decline should count as an anomaly and not be absorbed into the baseline.

**Combine: page only when volume and a second signal agree.**

```hcl
resource "datadog_monitor" "checkout_drop_page" {
  name    = "Checkout: traffic drop confirmed by an independent signal"
  type    = "composite"
  query   = "${datadog_monitor.checkout_volume_wow.id} && ( ${datadog_monitor.edge_5xx_ratio.id} || ${datadog_synthetics_test.checkout_journey.monitor_id} )"
  message = "Traffic is down AND the edge is failing or the outside-in probe fails. @pagerduty-checkout"
  tags    = ["team:checkout"]
}
```

**Deploys.** In order of preference:

1. Remove the cause: warm-up before readiness, slower roll, connection pre-fill (J35, S01, S03). A deploy that degrades users for two minutes, several times a day, is real budget spend.
2. Make monitors deploy-tolerant by construction: aggregate across the service rather than `by {pod_name}`; set `new_group_delay` (seconds) where grouping by host or pod is needed; alert on SLO burn rate with a long window, which a two-minute blip cannot trip (O35).
3. Make deploys visible: unified `version` tag on metrics and traces, deployment events on the timeline, so the first graph an on-call engineer sees shows "new version started here".
4. Judge the deploy with a purpose-built comparison: canary against a concurrent baseline (O09), with automatic rollback.
5. Last resort: a short, scoped, automatically expiring downtime created by the pipeline for specific cause-level monitors only, never for SLO or synthetic monitors (O30 explains how forgotten mutes cause outages with no alert).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Static threshold | Trivial to reason about; no history needed | Wrong for any seasonal level | Hard limits (disk 90%, certificate days, queue age vs objective), and absolute floors |
| Ratio against an objective | Seasonality cancels; maps directly to user harm | Needs a denominator with enough events; says nothing about volume | Errors and latency, always |
| Week-over-week comparison | Explainable; no training; works from week two | Wrong after an abnormal week; noisy at low volume | Business and traffic volume |
| Anomaly monitor | Handles daily and weekly shape and trend | Needs three or more clean periods; opaque band; adapts to slow failures (`agile`) or fires on legitimate growth (`robust`) | High-volume, regular metrics with stable history |
| Forecast monitor | Warns before a limit is reached | Extrapolation fails on step changes | Disk, quota, certificate-style "time until full" |
| Outlier monitor | Finds the one host or zone unlike its peers; immune to seasonality because peers share it | Needs homogeneous groups | One bad instance behind a balancer (N05) |
| Composite monitor | Higher precision by requiring agreement | Lower recall and later detection; more moving parts | Volume signals, noisy single signals |
| Watchdog (automatic detection) | Finds things nobody wrote a monitor for | Not tuned to your objectives; unsuitable as the only pager | Triage aid and investigation starting point |

### How the fix itself can fail

- **The anomaly model learns the outage.** After two days of degraded traffic, an adaptive band accepts the new level as normal and the monitor recovers by itself. Guard: `robust` for signals that should be stable, plus a week-over-week or absolute floor that does not adapt.
- **Last week was abnormal.** A holiday, a campaign or an incident a week ago makes the ratio fire or go deaf. Guard: compare with the minimum or median of the previous two or three weeks, and schedule known calendar events.
- **Composite monitors hide real problems.** An `&&` of two conditions fires only when both do; if the second signal is itself broken or in no-data, the page never comes. Guard: keep each component visible as a ticket-level alert, and test the composite in a game day.
- **Ratios at low volume.** At night, 2 errors in 40 requests is 5%. Guard: minimum-volume conditions, longer windows at low traffic, or SLO burn rates whose long windows carry enough events (O35 follow-up 5).
- **Deploy suppression swallows a bad deploy.** A blanket mute for ten minutes after each deploy hides exactly the period in which most incidents start. Guard: never mute symptom monitors; rely on canary analysis for the deploy window.
- **Legitimate growth looks anomalous.** A successful launch doubles traffic and the anomaly monitor pages. Guard: direction-specific monitors (`below` for drops) and capacity handled separately.

### Follow-ups

**1.** An anomaly monitor computes, from past data, a band in which the metric is expected to lie at this moment, and alerts when the metric is outside the band for a set fraction of a trigger window. A forecast monitor extrapolates a metric forward and alerts if the projection crosses a threshold within a horizon, which suits monotonic resources such as disk. Anomaly detection fails when history is short (under three periods), contaminated by incidents or migrations, when the metric is sparse or bursty (the band becomes very wide or meaningless), when the business legitimately changes level, and when the degradation is slow enough to be learned. Both are also harder to explain at 3 a.m. than "30% below last week", and an alert the responder does not understand gets ignored.

**2.** Whenever a natural denominator or reference exists. Error and latency signals should always be ratios against an objective: no model is needed and the result maps directly to budget. For volume, a ratio to last week is better when history is short, when the weekly cycle is strong and stable, when you want a threshold a product owner can agree to ("page if orders are below 60% of last week"), or when a ratio between segments is available: orders per session, mobile logins as a share of all logins, one region's traffic share against its usual share. Peer ratios are the most robust of all because both sides experience the same seasonality and the same holidays.

**3.** By requiring independent evidence. Combine a volume anomaly with an edge error ratio or a failing synthetic test; combine a latency symptom with a minimum request count; require two of three probe locations to fail. Use two windows on the same signal (a long one to establish significance and a short one to confirm it is still happening), which is the burn-rate pattern in O35. Route by confidence: one signal alone creates a ticket or a channel message, agreement pages. Group notifications by service so one fault produces one page, and suppress dependents when the upstream alert is already firing (O29).

**4.** First by making deploys less disruptive, since the alerts are partly telling the truth. Then by making monitors indifferent to instance churn (service-level aggregation, `new_group_delay`, long-window burn rates). Then by correlation: every metric and trace carries `version`, the pipeline emits a deployment event, and the alert message includes the last deploy time, so the responder's first hypothesis is tested in seconds. Then by delegating the deploy-time judgement to canary analysis with automated rollback (O09, O12). What I would not do is mute alerts around deploys as a general policy: change is the largest single cause of incidents, so that is the window in which detection matters most.

**5.** With the same vocabulary as any classifier. Precision: of the times it fired, what fraction needed action? Recall: of the incidents that should have fired it, what fraction did? Plus detection time and reset time. Worked example: over a quarter, a monitor fired 40 times, 6 needed action, and it missed 2 of 8 relevant incidents. Precision is 6/40 = 15%, recall is 6/8 = 75%. That monitor is training people to ignore it. Collect the data cheaply: a one-click "actionable or not" on each page, and a postmortem field "which alert detected this, and which should have". Review monthly; any paging alert under roughly 50% precision is fixed, demoted to a ticket or deleted, and every missed incident produces either a new alert or a recorded decision not to have one.

### What a weak answer misses

- It reaches for anomaly detection for everything, including error and latency signals that a ratio handles without any model.
- It does not know the history requirement or the failure modes (learning the outage, contaminated baselines).
- It proposes muting alerts during deploys.
- It never measures whether the alerts are any good.
- It treats the post-deploy degradation as a monitoring problem only, when part of it is a real warm-up defect.

Related: O09 (canary analysis), O29 (alert hygiene), O30 (missing data, mutes), O32 (business-volume monitors), O35 (burn rates), J35, S01, S03, N05.

---

## O34 — Define SLOs for checkout

### The 60-second answer

"Five nines" over 30 days is 26 seconds of total failure. Our detection alone takes longer than that, and checkout has a hard dependency whose own commitment is 99.9%, so the target is not merely expensive, it is arithmetically unavailable without redesign. I would say that plainly, with the numbers, and offer what can be done. First, replace server uptime with indicators measured where the user is: of valid checkout requests arriving at the load balancer, the fraction that succeed, and the fraction that succeed within a latency threshold. Second, set an initial target from what users need and what we actually achieve, probably 99.9% availability and 99% under two seconds over a rolling 28 or 30 days, and show what each further nine costs. Third, do the dependency arithmetic: three hard dependencies at about three nines each cap us near 99.7% unless we soften them with a second payment provider, retries and degraded modes, so that work becomes the roadmap for a higher target. Fourth, note that 5 requests per second at night is still enough volume for a request-based objective, but that request-weighting makes night outages nearly invisible, and decide deliberately whether that is acceptable. Finally, give the objective an owner, a review cadence and a consequence (O36), or it is a number on a slide.

### Mechanism from first principles

**Definitions.** A service level indicator (SLI) is a ratio: good events divided by valid events. A service level objective (SLO) is a target for that ratio over a window. The error budget is `1 − SLO`: the amount of failure the business has agreed to tolerate, which is also the amount of risk available to spend on change.

**Why uptime is the wrong indicator.** "The servers were up" is a statement about processes. Checkout can fail with every process up (a provider outage, a bad release returning errors quickly, an expired certificate as in O32), and can work with half of them down. An indicator must move when users are hurt and stay still when they are not.

**What the nines mean in time (30-day window, total outage equivalent).**

| Target | Budget | Full-outage minutes per 30 days | What fits inside it |
|---|---|---|---|
| 99% | 1% | 432 min (7.2 h) | Several bad incidents |
| 99.9% | 0.1% | 43.2 min | One incident detected and rolled back promptly |
| 99.95% | 0.05% | 21.6 min | One fast rollback |
| 99.99% | 0.01% | 4.32 min | Only automated detection and automated mitigation |
| 99.999% | 0.001% | 26 s | Nothing a human is involved in |

**In requests, for this scenario.** Assume, for arithmetic, 16 hours a day at 300 requests per second and 8 hours at 5.

- Day: 16 × 3,600 × 300 = 17,280,000 requests. Night: 8 × 3,600 × 5 = 144,000. Total 17,424,000 per day, 522,720,000 per 30 days.
- Budget at 99.9%: 522,720 failed checkouts per 30 days. At 99.999%: 5,227, which is 17 seconds of failure at peak.
- Night is 144,000 / 17,424,000 = 0.83% of traffic.

**Dependencies bound the result.** If checkout fails whenever any hard dependency fails, availabilities multiply:

```
 checkout's own logic   payment provider    inventory service    database
       99.95%        x      99.9%        x      99.95%        x   99.95%   =  99.75%
                                                                  (about 108 minutes per 30 days)
```

0.9995³ = 0.998501; × 0.999 = 0.997502. With a provider committed to 99.9%, checkout cannot honestly promise more than 99.9% even if everything else were perfect. The rule of thumb from "The Calculus of Service Availability" is that a critical dependency should be one nine better than the service that depends on it. To exceed the chain you must change its shape: make dependencies redundant (two providers in parallel fail together only if both fail, ideally 1 − 0.001² if failures were independent, which they never fully are) or soft (checkout proceeds without them in a degraded mode).

**Request-based versus time-based indicators.** A request-based SLI weights each request equally, so it weights each hour by its traffic. A complete outage for one whole night (8 hours) fails 144,000 requests: 27.5% of the monthly budget. Counted in time, the same outage is 480 minutes against a 43.2-minute allowance, eleven times the budget. Neither is wrong; they answer different questions ("what fraction of customers were failed" against "what fraction of the time was the service unusable"). The choice must be made knowingly.

### Diagnosis

For a design question, this is gathering the evidence to choose indicators and targets.

1. **Find out what users and the business need.** Abandonment against latency from analytics; revenue per minute at peak and at night; any contractual commitment. If two seconds of latency already loses a measurable share of conversions, the latency threshold is not a matter of taste.
2. **Measure what is achieved today, at the right place.** Compute the candidate SLI for the last 90 days from load-balancer data, not from service metrics.

```sql
-- Load-balancer access logs in the warehouse: availability and latency SLIs per day
SELECT date_trunc('day', ts)                                              AS day,
       count(*) FILTER (WHERE status NOT BETWEEN 400 AND 499)             AS valid,
       count(*) FILTER (WHERE status < 400)                               AS good,
       round(100.0 * count(*) FILTER (WHERE status < 400)
             / nullif(count(*) FILTER (WHERE status NOT BETWEEN 400 AND 499), 0), 4) AS availability_pct,
       round(100.0 * count(*) FILTER (WHERE status < 400 AND duration_ms <= 2000)
             / nullif(count(*) FILTER (WHERE status NOT BETWEEN 400 AND 499), 0), 4) AS fast_and_good_pct
FROM   lb_access_log
WHERE  path = '/v1/checkout' AND method = 'POST'
  AND  ts >= now() - interval '90 days'
GROUP  BY 1 ORDER BY 1;
```

If the last 90 days came in at 99.82%, announcing 99.99% creates an objective that is violated on day one and ignored by day ten.

3. **Compare with customer pain.** Lay incident and support-ticket dates over the daily SLI. Days users complained must be days the indicator dipped. If not, the indicator is measuring the wrong thing or at the wrong place.
4. **Inventory dependencies** as hard or soft, with their measured (not promised) availability as seen from checkout (O31's per-dependency view).
5. **Check volume per window and per slice.** At 5 requests per second, a five-minute window still holds 1,500 requests. But a slice such as one payment method at night may hold five, and that changes how alerts must be built.

### Fix

**The specification.**

| | Availability | Latency |
|---|---|---|
| Valid events | `POST /v1/checkout` requests reaching the public load balancer, excluding 4xx caused by the client (validation, authentication) and tagged synthetic probes | Same |
| Good events | Response status below 400, or a deliberate business outcome (card declined) | Good by availability and total time at the load balancer of 2,000 ms or less |
| Measured at | Load balancer (server-side truth), cross-checked by an outside-in synthetic journey (O32) | Load balancer |
| Target | 99.9% | 99% |
| Window | Rolling 30 days (28 if weekly alignment matters for reporting) | Same |
| Owner | Checkout engineering manager; product owner countersigns | Same |

Two notes on "valid". Excluding all 4xx is a risk: a bad release that rejects valid carts with 400 would be invisible, so alert separately on the 4xx ratio shifting. And 429 or 503 from our own load shedding counts as bad: the user was refused.

**As code (Datadog, Terraform).** Availability from load-balancer counts; latency from an application counter that classifies each request, which keeps the SLI a ratio of counts.

```hcl
resource "datadog_service_level_objective" "checkout_availability" {
  name        = "Checkout availability (load balancer)"
  type        = "metric"
  description = "Valid checkout requests answered without a server-side failure."

  query {
    numerator   = "sum:aws.applicationelb.request_count{env:prod,targetgroup:checkout}.as_count() - sum:aws.applicationelb.httpcode_elb_5xx{env:prod,targetgroup:checkout}.as_count() - sum:aws.applicationelb.httpcode_target_5xx{env:prod,targetgroup:checkout}.as_count()"
    denominator = "sum:aws.applicationelb.request_count{env:prod,targetgroup:checkout}.as_count()"
  }

  thresholds {
    timeframe = "30d"
    target    = 99.9
    warning   = 99.95
  }
  thresholds {
    timeframe = "7d"
    target    = 99.9
  }

  tags = ["service:checkout", "team:checkout", "journey:checkout", "tier:1"]
}

resource "datadog_service_level_objective" "checkout_latency" {
  name        = "Checkout latency: 99% within 2 s"
  type        = "metric"
  description = "Valid checkout requests that succeeded within 2,000 ms."

  query {
    numerator   = "sum:checkout.requests{env:prod,result:good,speed:within_2s}.as_count()"
    denominator = "sum:checkout.requests{env:prod,!result:client_error}.as_count()"
  }

  thresholds {
    timeframe = "30d"
    target    = 99
  }

  tags = ["service:checkout", "team:checkout", "journey:checkout", "tier:1"]
}
```

Metric and tag names for the load-balancer integration depend on your setup (which load balancer, which tags the integration applies); confirm them in the metric explorer before applying.

```java
// One counter, three bounded tags, incremented in a filter after the response is committed.
registry.counter("checkout.requests",
        "result", status >= 500 ? "server_error" : status >= 400 ? "client_error" : "good",
        "speed",  elapsedMs <= 2000 ? "within_2s" : "over_2s").increment();
```

**The response to "five nines", as I would put it to leadership.**

1. Five nines is 26 seconds a month, about 5,200 failed checkouts. One rollback consumes several months of it.
2. Our payment provider commits to 99.9%. Any promise above that is a promise that we will be more reliable than something we cannot control and cannot bypass today.
3. Here is what each level needs: 99.9% is reachable now with disciplined releases. 99.95% needs automated rollback and one softened dependency. 99.99% needs a second payment provider with automatic fail-over, multi-zone or multi-region database fail-over tested regularly (D20), an asynchronous "order accepted, payment pending" mode, and fully automated mitigation. Five nines for a system with third-party hard dependencies is not a responsible commitment.
4. Proposal: adopt 99.9% now, publish it, alert on it, and review quarterly with the cost of the next step on the table.

**Rollout.** Month 1: SLOs in reporting mode, weekly review of whether dips match user pain. Month 2: burn-rate alerts (O35) replace threshold alerts. Month 3: error budget policy agreed (O36). Then quarterly target review.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Measure at load balancer | Sees failures the service cannot report (crashes, timeouts, refused connections) | Blind before the edge; coarse tags | Default for request SLIs |
| Measure in the service | Rich tags, business outcome known | Misses everything when the service is down or unreachable | Supplement; latency classification and business correctness |
| Measure at the client (RUM, synthetics) | Closest to the user | Noisy, includes networks you do not control; partial coverage | Cross-check and journey-level reporting |
| Request-based SLI | Proportional to customers affected; precise | Quiet hours barely count | High-volume services |
| Time-slice SLI (good minutes) | Night outage counts as much as a day one | A minute with 1% errors and one with 100% count the same | Low or very uneven traffic; contractual uptime |
| Rolling 30-day window | Always reflects recent experience; no reset cliff | A bad day haunts for 30 days | Engineering decisions and alerting |
| Calendar month or quarter | Matches reporting and contracts | Budget resets regardless of recent pain | External commitments |
| Tighter target | Better user experience if met | Each nine costs roughly an order of magnitude more effort; slows delivery | Only when users can perceive the difference |

### How the fix itself can fail

- **The indicator does not track pain.** Excluding too much from "valid" (all 4xx, all timeouts by clients) makes the SLI flattering. Guard: the monthly check of SLI dips against tickets and incidents, and a separate alert on excluded categories.
- **Target above reality.** An SLO permanently in violation teaches everyone to ignore it. Start at or just below what is achieved and tighten.
- **Target far below reality.** Users come to depend on the delivered level, not the promised one; then spending the budget hurts them. Either tighten the target or accept that the budget is real and spend it.
- **Averages across endpoints or tenants.** One SLO over all API traffic lets cheap, healthy `GET` traffic hide a broken `POST /checkout`. Define the SLO on the journey, and add per-segment views (payment method, region) as diagnostics.
- **Nobody acts on it.** Without a policy the number changes nothing (O36).
- **The metric pipeline is the weak link.** If load-balancer metrics arrive late or with gaps, the SLO reports optimistic numbers. Monitor the SLI's denominator for absence (O30).

### Follow-ups

**1.** A good indicator is a ratio of good to valid events that rises and falls with user experience, is measured as close to the user as is practical and reliable, is cheap to compute continuously, and is simple enough that product and engineering read it the same way. For checkout that means success and speed of the checkout request as observed at the load balancer, with "good" defined to include legitimate negative business outcomes (a decline is a correct answer). Measurement in the service alone is not acceptable for the SLI because the service cannot count what it never received or could not answer. The outside-in probe is not sufficient alone either, since it samples one path once a minute; it is the cross-check that catches what the load balancer cannot see.

**2.** From three inputs. What users need: the level below which they notice and leave, which for a checkout is high but not infinite because the client's own network is already around two or three nines. What it costs: each additional nine removes about 90% of the remaining budget and usually requires a different architecture, not more care. What is achieved: the last quarter's measured SLI, since a target above it is fiction and a target far below it is meaningless. Then pick a number that is slightly uncomfortable, publish it, and revise quarterly. The target is a business decision informed by engineering, which is why product must countersign it.

**3.** Hard dependencies in series multiply, so three dependencies at three nines each leave about 99.7% before our own failures. A single 99.9% provider caps us at 99.9%. The ways out are redundancy (a second provider with tested automatic fail-over; a database with fast, rehearsed fail-over), softening (cache inventory availability and reconcile after; accept the order and take payment asynchronously for returning customers within a risk limit), and retries with budgets for transient failures (N26). Each must be exercised regularly, because an untested fallback has the availability of its first real use (N24). I would also measure each dependency's availability from our side: a provider's reported uptime and what our requests experienced often differ.

**4.** At 5 requests per second it barely matters statistically: 18,000 requests an hour means one failure is 0.006%, and alert windows of five minutes still contain 1,500 events. Two real effects remain. First, request-weighting: night is 0.83% of traffic, so the SLO is nearly indifferent to night-time outages, and a team could meet 99.9% while being down for an hour every night. If night users matter (another time zone, business customers), add a time-slice SLO or a synthetic journey that must pass in 99.9% of minutes. Second, slices: a per-payment-method or per-region view at night can fall to a few requests an hour, where one failure in five is 20%. There, use longer windows, synthetic traffic, or aggregate the slices (O35 follow-up 5).

**5.** The team that can change the outcome owns it: the checkout engineering manager is accountable for meeting it, and the product owner co-owns the target because the budget is spent on their features. It is reviewed weekly in the team's operational review (budget remaining, burn, top contributors), monthly against user-pain evidence, and quarterly for the target itself. The consequence of missing it is written down in an error budget policy agreed in advance (O36). Changes to the definition are made by pull request to the Terraform above, so the history of the objective is auditable and nobody quietly redefines "good" during a bad month.

### What a weak answer misses

- It accepts or rejects "five nines" by opinion instead of converting it to seconds, requests and dependency arithmetic.
- It keeps measuring at the server, or reports uptime.
- It counts declines and client errors as failures, or excludes so much that the indicator cannot go down.
- It ignores that a request-based indicator makes quiet hours nearly free to break.
- It defines numbers without an owner, a review or a consequence.

Related: O28 (latency as fraction under threshold), O31 (per-dependency measurement), O32 (measurement points), O35 (alerting on the budget), O36 (policy), N24, N26, D20.

---

## O35 — The alert fires on blips and misses slow burns

### The 60-second answer

The alert asks "is the error rate high right now?", but the thing we care about is "are we spending the error budget fast enough that someone must act?". Those differ in both directions. A two-minute spike to 2% is loud and costs a fraction of a per cent of the month's budget. A steady 0.3% is quiet, three times the allowed rate, and exhausts a 30-day budget in ten days. So I alert on burn rate: the observed error ratio divided by the budget ratio. I use the multi-window, multi-burn-rate scheme from the Site Reliability Engineering (SRE) Workbook: page when the burn rate exceeds 14.4 over both the last hour and the last five minutes (2% of the budget gone in an hour), page when it exceeds 6 over six hours and thirty minutes (5% gone), and open a ticket for a slow burn (1 over three days and six hours in the Workbook; in Datadog, where the long window is capped at 48 hours, a burn of 2 to 3 over 24 hours and 2 hours). The long window makes the alert significant, the short window makes it stop soon after the problem stops. Under this scheme the 0.3% burn raises a ticket within about a day having spent 10% of the budget, and the brief spikes do not page at all. I would also point out that the scenario's arithmetic does not close by itself, and say what must have been true.

### Mechanism from first principles

**Burn rate.** For a 99.9% objective the budget ratio is 0.1%. Burn rate = observed error ratio / 0.1%. At burn rate 1 the budget lasts exactly the window. Time to exhaustion = window / burn rate. Budget consumed in a period = burn rate × period / window.

| Error ratio | Burn rate | 30-day budget exhausted in | Budget consumed per hour |
|---|---|---|---|
| 0.1% | 1 | 30 days | 0.14% |
| 0.3% | 3 | 10 days | 0.42% |
| 0.6% | 6 | 5 days | 0.83% |
| 1% | 10 | 3 days | 1.39% |
| 1.44% | 14.4 | 50 hours | 2% |
| 10% | 100 | 7.2 hours | 13.9% |
| 100% | 1,000 | 43.2 minutes | 139% |

**Why the existing alert is wrong twice.** A spike to 2% for six minutes fires it. Cost: burn rate 20 × 6 minutes / 43,200 minutes = 0.28% of the budget. A human was woken for a quarter of one per cent. Meanwhile 0.3% never crosses 1%, so the alert is structurally unable to see any burn rate below 10, however long it lasts.

**Reconciling the scenario honestly.** The scenario says 0.3% for three days consumed the whole month's budget. With uniform traffic, burn rate 3 for 3 days consumes 3 × 3 / 30 = 30% of the budget, not 100%. For the statement to be true, one of these must hold:

1. *The budget was already about 70% spent* when the slow burn began. Then 30% finishes it. This is the most likely reading, and it is why the remaining budget, not only the rate, belongs in the alert message.
2. *Traffic was not uniform.* The budget is a count of requests, not of hours. Budget consumed = 0.3% × (requests in the three days) / (0.1% × requests in the window) = 3 × R3 / R30. That equals 100% if those three days carried a third of the window's requests, which is plausible for a sale period. Time-based burn arithmetic silently assumes flat traffic.
3. *The true average was nearer 1%.* A burn rate of 10 exhausts the budget in exactly three days. An error rate hovering around 1%, repeatedly dipping below, would never satisfy "above 1% for five consecutive minutes", and might be remembered as "about 0.3%" from a dashboard that averaged it down (O28).

Whichever it was, the design conclusion is the same: the alert must be expressed in budget terms.

**Why two windows.** A single long window (burn above 14.4 over one hour) has good precision but a slow reset: after a ten-minute total outage the one-hour average stays above 1.44% until the bad minutes leave the window, so the alert keeps firing for most of an hour after recovery. A single short window resets fast but fires on blips. Requiring both means "enough budget has been spent to matter" and "it is still being spent now".

```
 error ratio
  10% |      ########                                  10-minute incident at 10% (burn 100)
      |      ########
 1.44%|- - - - - - - - - - - - - - - - - - - - - - -   14.4 x budget
      +------|-------|------------------------------------|----> time
            t0     t0+10m                               t0+70m
 1h avg :    rises; crosses 1.44% at ~8.6 min ........... stays above until ~t0+61m
 5m avg :    crosses in ~43 s ; back under 1.44% about 4-5 min after t0+10m
 alert  :    FIRES at ~8.6 min                RESOLVES ~t0+15m   (not t0+61m)
```

**Detection time.** With a steady burn rate `b` starting from a clean state, a window of length `W` with threshold `B` trips when `b × t / W ≥ B`, so `t = W × B / b` for `b ≥ B`. The budget spent at that moment is `B × W / window`, independent of `b`: 2%, 5% and 10% for the three Workbook rules.

| Error ratio (burn) | Rule that fires | Time to fire | Budget spent when it fires |
|---|---|---|---|
| 100% (1,000) | 14.4 over 1 h and 5 m | 60 min × 14.4 / 1,000 = 52 s | 2% |
| 10% (100) | 14.4 over 1 h and 5 m | 8.6 min | 2% |
| 1.44% (14.4) | 14.4 over 1 h and 5 m | 60 min | 2% |
| 1% (10) | 6 over 6 h and 30 m | 6 h × 6 / 10 = 3.6 h | 5% |
| 0.6% (6) | 6 over 6 h and 30 m | 6 h | 5% |
| 0.3% (3) | 1 over 3 d and 6 h (ticket) | 72 h × 1 / 3 = 24 h | 10% |
| 0.1% (1) | none | never, by design | on plan |

### Diagnosis

1. **Replay history through both designs.** Take 90 days of the SLI and compute, for every moment, the current alert's state and the burn-rate rules' states. Count pages, and check each real incident.

```promql
# Recording rules: error ratio over each window (Prometheus form, as in the SRE Workbook)
- record: job:slo_errors_per_request:ratio_rate5m
  expr: sum(rate(http_requests_total{job="checkout",code=~"5.."}[5m]))
      / sum(rate(http_requests_total{job="checkout"}[5m]))
# ...the same for 30m, 1h, 6h, 3d
```

2. **Cost each historical page in budget.** For each firing of the 1%-for-5-minutes alert, compute budget consumed during the event. If the median is under 0.5%, the alert is paging for noise.
3. **Find the slow burns.** Plot the 24-hour and 3-day burn rates. Any stretch above 1 that produced no alert is a miss.
4. **Check the SLI's volume.** Events per five-minute window at the quietest hour. If it is under a few hundred, the short windows need care (follow-up 5).
5. **Confirm the alert message will be actionable**: it must state the burn rate, the budget remaining, and link the dashboard that splits errors by endpoint, version and dependency.

### Fix

**Immediate.** Add the slow-burn ticket alert today; it is the gap that cost a month's budget. Then replace the threshold page with the two fast-burn pages and delete the old alert after a week of running both in parallel.

**Prometheus form (multi-window, multi-burn-rate, 99.9% objective).**

```yaml
groups:
- name: checkout-slo-burn
  rules:
  - alert: CheckoutErrorBudgetFastBurn
    expr: |
      (
        job:slo_errors_per_request:ratio_rate1h{job="checkout"} > (14.4 * 0.001)
      and
        job:slo_errors_per_request:ratio_rate5m{job="checkout"} > (14.4 * 0.001)
      )
      or
      (
        job:slo_errors_per_request:ratio_rate6h{job="checkout"} > (6 * 0.001)
      and
        job:slo_errors_per_request:ratio_rate30m{job="checkout"} > (6 * 0.001)
      )
    labels: { severity: page }
    annotations:
      summary: "Checkout is burning its 30-day error budget at more than 6x"
  - alert: CheckoutErrorBudgetSlowBurn
    expr: |
      job:slo_errors_per_request:ratio_rate3d{job="checkout"} > (1 * 0.001)
      and
      job:slo_errors_per_request:ratio_rate6h{job="checkout"} > (1 * 0.001)
    labels: { severity: ticket }
```

**Datadog form.** Burn-rate alerts are a monitor of type `slo alert` on the SLO defined in O34. Datadog limits the long window to between 1 and 48 hours, so the Workbook's three-day rule becomes a 24-hour rule. Datadog's documented suggestion for a 30-day target is 14.4 (1 h / 5 m), 6 (6 h / 30 m) and 3 (24 h / 120 m). Because the scenario's burn was exactly 3 and the comparison is strict, I set the slow rule at 2.

```hcl
locals {
  slo_id = datadog_service_level_objective.checkout_availability.id
}

resource "datadog_monitor" "checkout_burn_fast" {
  name    = "Checkout SLO: fast burn (2% of budget in 1 h)"
  type    = "slo alert"
  query   = "burn_rate(\"${local.slo_id}\").over(\"30d\").long_window(\"1h\").short_window(\"5m\") > 14.4"
  message = "Burning the 30-day budget at over 14.4x. At this rate it is gone in about 2 days. Dashboard: <link>. Runbook: <link>. @pagerduty-checkout"
  monitor_thresholds { critical = 14.4 }
  priority = 1
  tags     = ["team:checkout", "slo:checkout-availability"]
}

resource "datadog_monitor" "checkout_burn_medium" {
  name    = "Checkout SLO: sustained burn (5% of budget in 6 h)"
  type    = "slo alert"
  query   = "burn_rate(\"${local.slo_id}\").over(\"30d\").long_window(\"6h\").short_window(\"30m\") > 6"
  message = "Burning the budget at over 6x for hours. @pagerduty-checkout"
  monitor_thresholds { critical = 6 }
  priority = 2
  tags     = ["team:checkout", "slo:checkout-availability"]
}

resource "datadog_monitor" "checkout_burn_slow" {
  name    = "Checkout SLO: slow burn (ticket)"
  type    = "slo alert"
  query   = "burn_rate(\"${local.slo_id}\").over(\"30d\").long_window(\"24h\").short_window(\"2h\") > 2"
  message = "Budget is being spent at more than twice the sustainable rate for a day. Investigate in working hours. @slack-checkout-ops"
  monitor_thresholds { critical = 2 }
  priority = 3
  tags     = ["team:checkout", "slo:checkout-availability"]
}

resource "datadog_monitor" "checkout_budget_consumed" {
  name    = "Checkout SLO: 75% of error budget consumed"
  type    = "slo alert"
  query   = "error_budget(\"${local.slo_id}\").over(\"30d\") > 75"
  message = "75% of the 30-day budget is gone. Review planned risky changes (error budget policy, O36). @slack-checkout-ops"
  monitor_thresholds { critical = 75 }
  tags    = ["team:checkout", "slo:checkout-availability"]
}
```

The last monitor covers what burn-rate rules cannot: a burn that stays just under every threshold, and the case where earlier incidents left little budget.

At burn 3 the slow rule (threshold 2 over 24 hours) fires after 24 h × 2 / 3 = 16 hours, with 6.7% of the budget spent.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Raw threshold for N minutes | Simple | Poor precision and poor recall at once, as in the scenario | Not for SLO-backed services |
| Single window, single burn rate | Budget-based; simple | Either slow to reset (long window) or noisy (short window); one sensitivity only | Small, low-criticality services |
| Multi-window, multi-burn-rate | Good precision and recall; fast reset; severity matched to speed of burn | More rules; harder to explain at first | Default for anything with a pager |
| Budget-consumed alert | Catches cumulative spend however slow | Not timely; says nothing about now | Always as a complement, routed to planning |
| Higher fast-burn threshold | Fewer pages | Later detection of mid-size incidents | When 2% per hour is tolerable and paging load is high |
| Lower ticket threshold | Catches slow burns sooner | More tickets about noise near burn 1 | When budgets are routinely exhausted by slow burns |

### How the fix itself can fail

- **Low volume makes short windows meaningless.** Three requests in five minutes, one failed: 33% error ratio, burn 333, page. Guard: minimum request count per window, or the low-traffic adaptations in follow-up 5.
- **The SLI is wrong, so the alert is wrong.** If the denominator disappears (no traffic), the ratio is undefined and no burn alert fires (O30). Pair it with a traffic-absence monitor and a synthetic probe.
- **Slow-burn tickets are ignored.** A ticket nobody owns is the same as no alert. Route it to the on-call engineer's working-hours queue with an expectation that it is triaged the same day.
- **Burn-rate alerts during planned work.** A migration that knowingly spends budget pages repeatedly. Decide in advance: either the work is done within budget quietly, or the page is expected and acknowledged; do not mute SLO alerts by habit.
- **Uniform-traffic assumption.** Budget in the tool is counted in events; my mental arithmetic in hours is approximate. On a peak day a burn rate of 3 spends far more than 10% per day. The budget-consumed alert is the guard.
- **Thresholds copied to a different window.** 14.4 corresponds to 2% in one hour only for a 30-day window. For 7 days the same 14.4 is 8.6% in an hour. Derive thresholds from the budget fraction for the window in use.

### Follow-ups

**1.** Burn rate is how fast the service consumes its error budget relative to the rate that would consume it exactly over the SLO window: observed error ratio divided by `1 − SLO`. It is dimensionless. One means "on course to finish the window with zero budget left"; below one, budget accumulates relative to plan; above one, the budget will run out early, in `window / burn rate`. It converts an error ratio, which means nothing without the target, into a statement about time and risk that is comparable across services with different objectives.

**2.** Time to exhaustion is window divided by burn rate, so burn rate = 30 days / 2 days = 15. For a 99.9% objective that is an error ratio of 15 × 0.1% = 1.5%. Check: 1.5% for 48 hours out of 720 hours is 1.5% × 48 / 720 = 0.1% of all requests at uniform traffic, which is the whole budget. The Workbook's 14.4 is the nearby figure for "2% of the budget in one hour" (0.02 × 720 = 14.4), which exhausts the budget in 50 hours.

**3.** Multiple burn rates because incidents come in different speeds and deserve different urgency: a total outage must page in a minute, a 1% error rate should page within hours, and a 0.3% leak should become a ticket, not a 3 a.m. call. One threshold cannot be both fast for severe events and sensitive to mild ones. Multiple windows per burn rate because a long window alone resets slowly (it keeps alerting long after recovery) and a short window alone is noisy. Requiring both gives the significance of the long window and the recency of the short one; the short window is conventionally one twelfth of the long one.

**4.** Detection time for a steady burn `b` is `W × B / b`: 52 seconds for a total outage, 8.6 minutes at 10% errors, an hour at exactly 14.4×, 3.6 hours at 1% errors (via the 6× rule), about 24 hours at 0.3% (ticket rule; 16 hours with my Datadog variant). Budget spent at detection is 2%, 5% and 10% for the three rules. Reset time is governed by the short window: roughly 5 minutes, 30 minutes, and 6 hours (2 hours in the Datadog variant) after the error ratio returns to normal, instead of 1 hour, 6 hours and 3 days with single long windows. In practice add the metric pipeline's delay and the monitor's evaluation interval, typically a minute or two.

**5.** When a service sees a handful of requests an hour, one failure is a large error ratio and no short window is statistically meaningful. The options, in the order I would try them: generate synthetic traffic so there is a steady signal (accepting that it only tests the scripted path); aggregate several small services or endpoints that share a failure domain into one SLO and one alert; lengthen the windows and require a minimum number of failed events, not only a ratio; switch the indicator to time slices judged by a probe ("minutes in which the probe succeeded"); make single failures less harmful to users with client retries so they do not count as bad events; or accept a lower target or longer SLO window. What I would not do is keep the standard thresholds and tell the on-call engineer to tolerate the pages.

### What a weak answer misses

- It says "use burn rate" without the arithmetic linking burn rate, window, budget fraction and detection time.
- It does not notice that 0.3% for three days is 30% of a budget, not 100%, and so misses the role of remaining budget and of traffic weighting.
- It has no ticket-level path for slow burns, or no budget-consumed alert.
- It ignores reset time and why the short window exists.
- It applies the standard numbers to low-traffic services or to a different window without re-deriving them.

Related: O29 (what deserves a page), O30 (missing data), O33 (seasonality and precision/recall), O34 (the SLO itself), O36 (what to do when the budget is gone).

---

## O36 — The error budget is spent, and the launch is on Thursday

### The 60-second answer

There are two separate problems, and mixing them is why the room is arguing. One is Thursday's decision. The other is that there is no agreed rule, so the decision is being made by whoever argues hardest. On Thursday: I would not approve an ordinary full launch, and I would not impose a blanket freeze either. Users have already had a worse month than we promised, 130% of budget, and they do not care that a cloud provider caused most of it. That raises the cost of any further failure. But the launch's risk is independent of the provider's fault, and it can be reduced a great deal. My recommendation is to deploy dark on Thursday, expose it to 1% and then 5% behind a flag with automatic rollback on checkout guardrails, hold the marketing moment until the ramp is clean, freeze every other non-essential checkout change for the ten days, and have the accountable executive sign the exception in writing. If the feature cannot be flagged or ramped, it waits ten days. Then I write the policy that should have existed: thresholds, what happens at each, how dependency-caused incidents are treated (they count; the response differs), who can grant an exception, and who breaks a tie.

### Mechanism from first principles

**What the budget is for.** An SLO states how much unreliability users will tolerate. The error budget (`1 − SLO`) turns that into a quantity that can be spent, and nearly all of it is spent by change: releases, migrations, experiments. The budget is therefore the common currency between product ("ship") and engineering ("stabilise"). When it runs out, the agreement made in advance says reliability takes priority until users are back within the promise. Without that agreement, the same data produces a fight.

**The numbers.** Using O34's assumptions: 522,720,000 checkout requests per 30 days, a 99.9% objective, so a budget of 522,720 failed requests.

| Item | Failed requests | Share of budget |
|---|---|---|
| Budget for the window | 522,720 | 100% |
| Consumed so far (130%) | 679,536 | 130% |
| Provider incident ("mostly"; assume 85 points) | 444,312 | 85% |
| Everything else in 20 days | 235,224 | 45% |

Two readings follow. The delivered availability so far in the window is already below target: even with ten perfect days it finishes at 1 − 679,536 / 522,720,000 = 99.87%. And excluding the provider incident, the team's own burn was 45% of the budget in 20 of 30 days, a burn rate of 0.68: the service's own change process is not the problem this month.

**Rolling versus fixed windows.** "Ten days left" implies a fixed window. In a rolling 30-day window the budget does not reset; it recovers when the incident ages out, 30 days after it happened. If the incident was on day 8, a rolling budget stays negative until day 38. A calendar reset on day 30 would declare the service "healthy" with users having had exactly the same month. This is one reason to make decisions on the rolling view.

**Why "it was the provider" does not remove it.** The SLO measures what users experienced. If incidents caused by dependencies are excluded, the SLO becomes a measure of blame, not of experience, and the incentive to remove hard dependencies disappears. What cause changes is the response: a self-inflicted outage says "slow down and fix how we ship"; a dependency outage says "invest in tolerating that dependency" (multi-zone, multi-region, second provider, graceful degradation). The SRE Workbook's example policy has this shape: releases halt when the four-week budget is exceeded, and the cause determines whether the team must redirect its engineers to reliability work or may continue feature development (for example when the outage came from another team's service that is itself frozen and fixing the problem).

```
 budget consumed
 130% |                         ________________________   <- now (day 20)
 100% |- - - - - - - - - - - - / - - - - - - - - - - - - - policy threshold: releases halt
  75% |                       /                            <- 75%: risky changes need review
      |                      |  provider incident (85 points in one step)
  45% |              ......./
      |      ......'''                                     own burn ~0.68x: healthy
   0% +---------------------------------------------------> day of window
      0        8                 20          30
```

### Diagnosis

Evidence to collect before the decision meeting, in this order:

1. **Budget attribution.** Break consumption down by incident and by cause class (own change, own capacity, dependency, unknown). The SLO tool gives the total; the incident log gives the split.
2. **Was the provider incident fully outside our control?** Did we run in one availability zone or region by choice? Was fail-over available and untested? How long did detection and the decision to fail over take? Usually part of the 85 points is ours.
3. **The launch's risk profile.** Does it touch the checkout request path, the data model, a new dependency? Can it be deployed dark? Is there a flag, and has rollback been tested? What did it do under load in staging?
4. **Recent change failure rate for this service** (O14): of the last 20 production changes, how many caused an incident or rollback?
5. **Cost of delay**, stated by product in concrete terms: a contractual date, a marketing commitment, a seasonal window, or preference.
6. **Current burn.** Is the service burning now? If the last seven days are at burn rate below 1, the system is stable and the question is purely about added risk.

```sql
-- Budget attribution from the incident register joined to SLI data
SELECT i.incident_id, i.cause_class, i.started_at,
       sum(s.bad_events)                                         AS bad_events,
       round(100.0 * sum(s.bad_events) / 522720, 1)              AS pct_of_budget
FROM   incident i
JOIN   sli_minute s ON s.minute >= i.started_at AND s.minute < i.resolved_at
WHERE  i.service = 'checkout' AND i.started_at >= now() - interval '30 days'
GROUP  BY 1, 2, 3
ORDER  BY bad_events DESC;
```

### Fix

**The decision for Thursday.**

| Condition | Decision |
|---|---|
| Feature is behind a flag, can be ramped by percentage, rollback is tested, guardrails are automated | Proceed with a risk-reduced launch (below), with a written exception signed by the accountable executive |
| Feature requires an irreversible data migration or cannot be ramped | Delay until the budget has recovered; ship the reversible parts dark now |
| Service is currently burning above 1× | No launch; stabilise first |

Risk-reduced launch: deploy the code dark on Tuesday; enable for internal users Wednesday; 1% Thursday morning, 5% Thursday afternoon, 25% Friday only if guardrails held; no ramp steps outside staffed hours; automatic flag-off if the checkout burn rate for the exposed cohort exceeds a set limit; all other non-essential checkout changes paused for ten days; the public announcement tied to reaching 100%, not to Thursday.

**The provider incident's action.** A P0 item, funded now: remove or soften the dependency that turned a provider fault into 85% of a month's budget (multi-zone or multi-region deployment, tested fail-over, a degraded mode).

**The policy (example text, short enough to be read).**

```text
ERROR BUDGET POLICY — Checkout                               Owner: Engineering Manager, Checkout
Agreed by: Product Director (Checkout), Engineering Director, SRE lead.   Review: every 6 months.

1. Objective. 99.9% of valid checkout requests succeed, rolling 30 days (definition: SLO repository).
   All user-visible failures count, whatever the cause, including dependencies and providers.

2. Normal operation (budget consumed < 75%). Releases proceed under the standard release process.

3. Caution (75% to 100% consumed).
   - Changes to the checkout path require a staged rollout with automated rollback.
   - No two risky changes in the same week. Planned migrations are rescheduled where possible.

4. Exhausted (> 100% consumed).
   - Feature releases to checkout halt until the rolling budget is positive.
   - Exempt: fixes for P0 incidents, security fixes, and changes whose purpose is reliability.
   - The team spends at least 50% of engineering time on reliability items from postmortems.
   - If the budget was exhausted mainly by a dependency outside the team's control, the release
     halt still applies by default; the team's reliability work targets tolerance of that dependency.

5. Exceptions. A release during an exhausted budget requires written approval from the Engineering
   Director AND the Product Director, recording: business reason, risk reduction (flag, ramp,
   rollback test), and the reliability work committed in exchange. Exceptions are reported monthly.

6. Single incidents. Any incident consuming > 20% of the 30-day budget requires a postmortem with
   at least one P0 action. A class of incident consuming > 20% in a quarter gets a P0 item in the
   next quarter's plan.

7. Repeated exhaustion. Budget exhausted in 2 of 3 consecutive windows triggers a review of the
   target and of investment, chaired by the VP Engineering, within 2 weeks.

8. Disputes about the calculation or the actions are escalated to the VP Engineering, whose
   decision is final.
```

The 20% rules and the halt-except-P0-and-security rule follow the SRE Workbook's published example; the 75% tier, the 50% figure and the exception clause are my additions and are for the signatories to tune.

**Rollout of the policy.** Draft it this week using this incident as the worked example. Agree it with product and the director before the next window, not during the next dispute. Wire it to the tooling: the 75% and 100% budget alerts from O35 notify the people named in the policy.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Full freeze until budget recovers | Lowest added risk; clear signal | Delays value; larger batch later (O14); penalises the team for a provider fault | Service still unstable, or launch not reducible |
| Ship as planned | Date kept | Risk to users who already had a bad month; teaches that the SLO has no consequence | Almost never; only when delay cost is far larger and explicit |
| Risk-reduced launch with signed exception (recommended) | Most of the value, a fraction of the risk; accountability recorded | Slower ramp; needs flags, guardrails, staffed hours | Feature is flaggable and reversible |
| Dark launch now, expose after the window | Integration risk retired early; exposure waits | Announcement moves | Marketing date is flexible |
| Exclude the provider incident from the SLO | Number turns green | SLO stops describing user experience; removes the incentive to fix the dependency | Never as an ad hoc edit; only via a policy rule defined in advance for out-of-scope traffic |
| Raise or lower the target now | — | Changing the target in the middle of a dispute destroys trust in it | Only at scheduled reviews |

### How the fix itself can fail

- **The exception becomes the norm.** If every launch gets a signed exception, the policy is decoration. Guard: exceptions are counted and reported; more than one or two a quarter triggers the clause on repeated exhaustion.
- **The freeze creates a big-bang release.** Ten days of held changes shipped together is riskier than the launch was (O14). Guard: keep shipping small, reliability-neutral changes to other paths; release the held changes one at a time afterwards.
- **"Reliability work" is relabelled feature work.** Guard: reliability items come from postmortem actions and are named in advance.
- **The flag is not a real kill switch.** A flag that needs a deploy to change, or whose off-state has never been exercised, gives false comfort (O11). Guard: turn it off in production during the 1% phase as a test.
- **Policy written by engineering alone.** Product does not feel bound by it, and the next dispute repeats. It must be co-signed.
- **Gaming the indicator.** Under a policy with teeth, there is pressure to redefine "valid" or "good". Guard: SLO definitions change only by reviewed pull request at scheduled reviews (O34).

### Follow-ups

**1.** It is a written agreement, made in advance, about what the organisation will do at defined levels of budget consumption: who stops what, what work is prioritised, what is exempt, how exceptions are granted and how disputes are settled. It must be agreed by the three parties whose interests conflict: the product owner (who gives up release speed), the engineering team (who commit to reliability work and to not hiding behind stability), and whoever carries operational responsibility (SRE or the team's own on-call), with a named executive as tie-breaker. Its value is that the argument happens once, calmly, with no particular launch at stake.

**2.** Yes, it counts against the SLO, because users experienced it and the SLO is a statement about their experience. It also counts because our architecture decided how much of the provider's fault reached users. What changes is the response. The freeze logic exists to stop a team from adding its own change risk on top of a self-inflicted problem; here the team's own burn was healthy, so I would direct the reliability effort at tolerance of the provider and treat the release halt as the default that an executive may waive with conditions. I would also separate reporting: show total budget and budget by cause, so the conversation with the provider and the internal conversation both have the right number.

**3.** Several. A staged launch behind a flag with automated rollback. A dark launch that deploys and exercises the code without exposing it. Launching to a segment (one country, employees, a percentage). Launching on Thursday but pausing all other change to the service, so the total risk in the window is no higher than normal. Trading: product gets the date, engineering gets the provider-tolerance work prioritised in the same sprint. Moving the date by exactly the time the budget needs to recover. Or shipping the reversible parts and holding the irreversible migration. The point is to present options with their risk, and to have the person accountable for both revenue and reliability choose.

**4.** Deploy separately from release, days ahead. Ramp by percentage with guardrail metrics evaluated per cohort (checkout success ratio and latency for exposed against unexposed users, O09), and automatic flag-off on breach. Test the rollback before the ramp, including data compatibility (O12). Load-test the new path at projected peak. Start ramps in the morning of a working day with the owning engineers present, and never before a weekend. Freeze unrelated change to the same service. Pre-write the incident plan: who is the incident commander, what the abort criterion is, and that aborting needs no approval (O38). Tell support and the status-page owner what is happening.

**5.** Repeated exhaustion means one of three things, and the data says which. The target is higher than the business is willing to pay for: then lower it openly, at a review, with product agreeing to what users will get. The investment in reliability is too low: then the policy's escalation gives the evidence for a quarter-level commitment (the Workbook's "P0 item in the quarterly plan" for a class of outage). Or the same class of failure recurs because postmortem actions are not done (O39): then the fix is in action tracking, not in the SLO. Organisationally: escalate to the named executive, review within two weeks, and if the service is supported by a central SRE team, they may hand operational responsibility back until it is within objective. What must not happen is the quiet option, in which the budget is exhausted every month and nothing changes.

### What a weak answer misses

- It answers "freeze" or "ship" without separating the decision from the missing policy, or without naming who decides.
- It excludes the provider incident from the SLO to make the problem go away.
- It offers no options between the two extremes and no conditions under which each applies.
- It does not notice that the team's own burn rate was healthy, which changes what the reliability work should be.
- Its policy has no exception path, no escalation and no rule for single large incidents.

Related: O34 (the objective), O35 (budget alerts), O09 and O11 (staged rollout and flags), O12 (rollback), O14 (batch size), O38 and O39 (incident handling and postmortems).

---

## O37 — An SLO for something with no requests

### The 60-second answer

"The job was green" is a statement about a process: it exited with code zero, or it is running. Nobody consumes a process. They consume its output: settlement files that must exist by a certain hour, and enriched records that must be complete and correct. So the indicators are measured on the output, from outside the job. For the nightly settlement: freshness as a deadline ("settlement for business date D is complete and reconciled by 06:00"), completeness (output rows and amounts reconcile with the source ledger) and correctness (control totals balance). For the stream: freshness as end-to-end delay from event time to availability (99% within 60 seconds, plus a watermark-lag limit), completeness (records out against records in, per window) and correctness (the fraction of records passing validation, which is where a null field shows up within minutes, not days). Alerts follow from those: a deadline alert that fires because something did not happen by a certain time, an earlier progress-based warning, a validity-ratio burn alert, and a reconciliation mismatch alert. The checks run independently of the job, since a job cannot be trusted to report its own absence. And the targets are agreed with the consumers, because the pipeline's objective must be tighter than theirs.

### Mechanism from first principles

**Why request-style monitoring sees nothing.** A request-driven service fails loudly: a caller gets an error or waits. A pipeline has no caller waiting. It fails by absence (output not there yet) or by wrongness (output there, and incorrect). Neither produces an exception. A job that reads zero input rows because the upstream extract was empty succeeds. A stream whose lookup returns null for every record, and whose code treats null as "no enrichment available", succeeds 100% of the time by its own measure.

**The four pipeline indicators (SRE Workbook, "Data Processing Pipelines").**

| Dimension | Question | Typical indicator |
|---|---|---|
| Freshness | Is the output recent enough? | Batch: completion time against a deadline. Stream: age of the newest output, or fraction of records delivered within T of their event time |
| Completeness (coverage) | Is all the input represented in the output? | Output count and sums reconciled against input, per window or business date |
| Correctness | Is the output right? | Fraction of records passing validation rules; control totals; sampled comparison with an independent calculation |
| Throughput and isolation | Can it keep up, and does one tenant or partition starve others? | Processing rate against arrival rate; lag growth; per-partition skew |

**Event time, processing time and the watermark.** Each record has an event time (when it happened) and is processed later. A watermark is the pipeline's assertion "I have seen everything up to event time W". Watermark lag (`now − W`) is the freshness of the whole pipeline in one number, and unlike consumer lag in messages it is in time, comparable across topics and traffic levels.

```
 event time   ----e1---e2---e3---e4---e5---e6---e7---------------------> (things happen)
 processed    ---------p1---p2---p3----------------p4-p5-p6-p7---------> (pipeline stalls, then catches up)
 watermark W            ^e3 for a long time ..........^ jumps to e7
 lag = now - W          small | grows linearly while stalled | drops
                               \__ alert when lag > objective (e.g. 5 min)
```

**The scenario in numbers.** Settlement: assume the consumer deadline is 06:00. Finishing nine hours late means 15:00. A deadline alert would have fired at 06:00; a progress-based warning could have fired around 03:00, when the job had processed a fraction of what it normally has by then. With roughly 30 runs per window, each run is 3.3% of the SLI: one late night gives 96.7%, two give 93.3%. A "99.9%" target is meaningless at this granularity; the objective has to be phrased as a count ("at most one late run per quarter", which is 98.9% of about 91 runs) or by measuring lateness in minutes.

Stream: assume 2,000 records per second (state the assumption). Two days of null fields is 2,000 × 172,800 = 345.6 million bad records delivered to consumers, every one of which must be found and reprocessed. A validity-ratio check on a five-minute window would have seen 0% valid within five minutes, limiting the damage to 600,000 records: 576 times less.

### Diagnosis

1. **Ask the consumers what they need, and by when.** Finance needs the settlement file for bank submission at 07:00; the fraud model reads enriched records and tolerates one minute of delay. Those are the objectives; the pipeline's internal targets derive from them.
2. **Find out when the settlement actually finishes.** Ninety days of completion times, not statuses.

```sql
-- Completion time per business date, and how late against a 06:00 deadline
SELECT business_date,
       min(started_at)  AS started,
       max(finished_at) AS finished,
       greatest(interval '0', max(finished_at) - (business_date + 1 + time '06:00')) AS late_by,
       sum(rows_written) AS rows
FROM   settlement_run
WHERE  status = 'SUCCEEDED' AND business_date >= current_date - 90
GROUP  BY business_date
ORDER  BY business_date;
```

The distribution usually shows a creeping median (data growth) with a long tail (upstream lateness, retries). Both late nights will be visible, along with several near-misses nobody noticed.

3. **Reconcile stages.** Count and sum at each boundary for one business date.

```sql
-- Completeness: every ledger entry for the date is in exactly one settlement line
SELECT l.business_date,
       count(*)                                   AS ledger_rows,
       count(s.ledger_entry_id)                   AS settled_rows,
       count(*) - count(s.ledger_entry_id)        AS missing,
       sum(l.amount_minor)                        AS ledger_total,
       coalesce(sum(s.amount_minor), 0)           AS settled_total
FROM   ledger_entry l
LEFT   JOIN settlement_line s ON s.ledger_entry_id = l.entry_id
WHERE  l.business_date = date '2026-11-29'
GROUP  BY l.business_date;
-- healthy: missing = 0 and ledger_total = settled_total
```

4. **Profile the stream's output.** Null rate, distinct counts and value ranges per field per hour over the last month. The two-day null incident appears as a step; so do smaller ones.

```sql
SELECT date_trunc('hour', event_time)                              AS hour,
       count(*)                                                    AS records,
       round(100.0 * count(*) FILTER (WHERE merchant_category IS NULL) / count(*), 3) AS null_pct
FROM   enriched_payment
WHERE  event_time >= now() - interval '30 days'
GROUP  BY 1 ORDER BY 1;
```

5. **Trace why nothing alerted.** Monitoring was on job state and exit code; the null came from a lookup failure swallowed into a default; lateness had no deadline defined anywhere.

### Fix

**Immediate.** Add a deadline alert for settlement and a null-rate check on the stream's output today; both are small. Backfill the two days of bad records (the replay must be idempotent and must not re-trigger side effects, C40).

**Objectives.**

| Pipeline | Indicator | Objective |
|---|---|---|
| Settlement | Freshness: run for business date D complete and reconciled by 06:00 on D+1 | At most 1 late run per quarter; never later than 08:00 |
| Settlement | Completeness: `missing = 0` and totals equal | 100% of runs; a mismatch blocks publication |
| Stream | Freshness: records available within 60 s of event time | 99% over 28 days; watermark lag under 5 min in 99.9% of minutes |
| Stream | Correctness: records passing validation | 99.99% over 28 days |
| Stream | Completeness: output count against input count per hour, after allowed lateness | Within 0.01% |

**Stream instrumentation (Micrometer).** Validation failures are counted and routed, never silently defaulted.

```java
public void process(ConsumerRecord<String, Payment> rec) {
    registry.counter("enrich.records.in").increment();
    Enriched out = enricher.enrich(rec.value());

    List<String> violations = validator.check(out);            // e.g. "merchant_category_null"
    if (!violations.isEmpty()) {
        registry.counter("enrich.records.invalid", "rule", violations.get(0)).increment(); // bounded rule names
        quarantine.send(rec, violations);                       // dead-letter with reason; do not publish
        return;
    }
    publisher.send(out);
    registry.counter("enrich.records.out").increment();
    registry.timer("enrich.end_to_end.delay")
            .record(Math.max(0, System.currentTimeMillis() - rec.timestamp()), TimeUnit.MILLISECONDS);
}
```

Whether invalid records are quarantined or published with a flag is a consumer decision; either way they are counted.

**The deadline alert ("dead man's switch").** A small exporter, deployed and scheduled separately from the pipeline, queries the output table every minute and emits two gauges. It runs elsewhere so that a dead scheduler or cluster does not silence it.

```sql
-- settlement.overdue_seconds: 0 until the deadline passes without a reconciled run for yesterday
SELECT CASE
         WHEN EXISTS (SELECT 1 FROM settlement_run
                      WHERE business_date = current_date - 1
                        AND status = 'SUCCEEDED' AND reconciled)
           THEN 0
         ELSE greatest(0, extract(epoch FROM now() - (current_date + time '06:00')))
       END AS overdue_seconds;
```

```hcl
resource "datadog_monitor" "settlement_deadline" {
  name    = "Settlement for yesterday not complete by 06:00"
  type    = "query alert"
  query   = "max(last_5m):max:settlement.overdue_seconds{env:prod} > 0"
  message = "Yesterday's settlement has not completed and reconciled. Bank cut-off is 07:00. Runbook: <link>. @pagerduty-settlement"
  monitor_thresholds { critical = 0 }

  notify_no_data    = true      # the exporter itself going silent is an alert
  no_data_timeframe = 10
  tags              = ["team:settlement", "slo:settlement-freshness"]
}

resource "datadog_monitor" "enrich_validity" {
  name    = "Enrichment: valid-record ratio below objective"
  type    = "query alert"
  query   = "sum(last_10m):sum:enrich.records.invalid{env:prod}.as_count() / sum:enrich.records.in{env:prod}.as_count() > 0.001"
  message = "More than 0.1% of records failed validation in 10 minutes. Top rule: see dashboard. Consider pausing publication. @pagerduty-data-platform"
  monitor_thresholds { critical = 0.001 }
  on_missing_data = "show_and_notify_no_data"
  tags            = ["team:data-platform", "slo:enrich-correctness"]
}
```

Add an early warning for settlement: at 03:00 and 04:30, compare rows processed with the median for that time over the last four weeks and project the finish time; warn if the projection passes 06:00.

**Checks in the pipeline (dbt, as one example).** Declarative tests that fail the run before publication, and source freshness checks on inputs.

```yaml
sources:
  - name: ledger
    loaded_at_field: ingested_at
    freshness:
      warn_after:  {count: 2, period: hour}
      error_after: {count: 6, period: hour}
    tables:
      - name: ledger_entry

models:
  - name: settlement_line
    columns:
      - name: ledger_entry_id
        data_tests: [not_null, unique]
      - name: merchant_category
        data_tests: [not_null]
```

(`data_tests` is the key in recent dbt versions; older versions use `tests`.) Great Expectations, Deequ and Soda fill the same role in other stacks.

**Publication pattern.** Write, audit, then publish: the batch writes to a staging location, runs reconciliation and quality checks, and only then swaps the output into the place consumers read. A failed check leaves yesterday's correct data in place and pages, instead of publishing wrong data on time.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Monitor job status | Trivial | Blind to lateness, emptiness and wrongness | Only as a diagnostic |
| Deadline alert on output | Catches every cause of lateness, including "never started" | Fires at the deadline, with little time to react | Always, for every scheduled output |
| Progress-based early warning | Hours of lead time | Needs a baseline; false alarms when volume legitimately changes | Jobs with long runtimes and hard deadlines |
| In-line validation and quarantine | Bad records never reach consumers; minutes to detect | CPU per record; must decide block or pass | Streams feeding decisions or money |
| Block publication on failed checks | Correctness over freshness | A false-positive check delays good data | Financial and regulatory outputs |
| Publish and flag | Freshness over correctness | Consumers must honour the flag | Analytics, dashboards |
| Reconciliation counts between stages | Proves completeness; cheap | Detects loss, not wrong values | Every stage boundary |
| Data contracts with producers | Stops schema and semantic breaks at the source | Organisational effort; producers must adopt | Shared topics with several consumers (C37) |

### How the fix itself can fail

- **The watcher shares fate with the watched.** If the exporter runs on the same scheduler or cluster as the job, both die together. Guard: separate runtime, and `notify_no_data` on the exporter's own metric.
- **Checks that are too strict block good data.** A `not_null` on a field that is legitimately empty for a new merchant type stops settlement. Guard: checks are versioned and reviewed with the producer; each has a severity (block or warn) and an owner.
- **Checks that are too loose pass bad data.** A row-count check within ±20% passes a 15% loss. Guard: reconcile on keys and sums, not only counts, where the stakes are financial.
- **Validation counts the wrong denominator.** If invalid records are dropped before `records.in` is incremented, the ratio stays perfect. Count at entry, before any filtering.
- **Late data double-counted or lost.** Tightening watermarks to improve freshness drops legitimately late events; loosening them delays results. Make allowed lateness explicit and measure the fraction of records arriving after it.
- **Backfill causes a second incident.** Replaying two days of records at full speed starves live traffic or re-sends notifications. Guard: throttle replays, isolate them from live partitions, and make consumers idempotent (C40, N38).
- **Deadline alert on public holidays.** No settlement is expected and the alert fires. Encode the business calendar in the exporter's query, not as a manual mute (O30).

### Follow-ups

**1.** Freshness (how old is the newest correct output, or did it arrive by its deadline), completeness or coverage (is every input represented, exactly once), correctness (are the values right), and throughput with isolation (can it keep up with arrival, and does one partition, tenant or bad record stall the rest). I would add availability of the output to readers as a fifth where the serving layer is separate. These map to the two incidents directly: finishing nine hours late is a freshness failure; two days of nulls is a correctness failure. "Job success rate", the usual first choice, is none of them.

**2.** Freshness for batch: record the completion and reconciliation time for each business date and compare with the deadline; the indicator is the fraction of runs on time, or lateness in minutes. For streams: record `now − event time` when each record is published and report the fraction under a threshold; track watermark lag as a gauge; and insert synthetic marker records at the source at a fixed interval and measure their arrival, which works even when real traffic is zero. Completeness: count and sum per window at the source and at the sink, on the same key and the same window definition, and compare after the allowed lateness has passed; for batch, an anti-join from source to output for the business date, as in the SQL above. Report both absolute difference and ratio, and treat duplicates as failures too.

**3.** In layers. Schema checks at the boundary: types, required fields, enumerations, enforced by a schema registry and contract tests (C37). Record-level validation in the pipeline: nullness, ranges, referential checks, with failures counted by rule and quarantined. Aggregate checks on the output: null rate, distinct count and distribution of each important field against its recent history; control totals for money. Independent recomputation: a sample of records processed by a second implementation or reconciled against the system of record. And canary records with known expected output injected at the source. No single layer catches everything; the null-field incident would have been caught by the second and third within minutes.

**4.** With an alert whose condition is the absence of an event by a time, evaluated by something independent of the thing that should have produced it. Concretely: an exporter that reads the output and emits "seconds overdue", a monitor on that value, and no-data handling on the exporter so its silence also alerts. Alternatives with the same shape are heartbeat check-ins (the job pings a service on success; the service alerts if no ping arrives within the expected period) and a metric monitor that treats missing data as failure. For streams, the equivalent is watermark lag or the age of the last marker record. Then add a leading indicator, the projected finish time, because an alert at the deadline leaves no time to recover.

**5.** A consumer's objective cannot be better than the pipeline's, and its deadline is the pipeline's deadline plus the consumer's own processing time. So work backwards: finance must submit by 07:00 and needs 30 minutes, so settlement must be reconciled by 06:30, and the internal target is 06:00 to leave a margin for one retry. If the fraud model promises decisions on data no more than two minutes old, the stream's 99th percentile delay must be well under that. Write these down as a data contract per consumer: schema, semantics, freshness, completeness, what happens on violation (block or flag), and who is told. Use lineage to know which consumers are affected when an indicator is breached, and notify them automatically; a pipeline that silently delivers late or wrong data converts its incident into several downstream ones.

### What a weak answer misses

- It proposes "job success rate" or "job duration" as the indicator, which is what failed in the scenario.
- It measures inside the job, so a job that never ran reports nothing.
- It has no correctness indicator, or only schema checks.
- It states percentage targets for a once-a-day job without noticing that one run is 3.3% of a month.
- It sets objectives without the consumers, and has no plan for backfill after detection.

Related: O30 (alerting on absence), O31 (message age), O35 (burn rates and low event counts), C02, C37, C40, N38, D27; `System-design-prep/Interviews/12-solution-streaming-ingestion-pipeline.md`.

---

## O38 — Forty people on the call and nobody in charge

### The 60-second answer

The outage lasted three hours for organisational reasons: the fix existed after twenty minutes. Nobody had the authority to say "roll back now", so it was debated for an hour; nobody controlled who touched production, so three people made conflicting changes; and executives' questions landed in the working channel, so the people fixing the problem were also answering for it. I would run it with an incident command structure. One Incident Commander (IC), who does not touch a keyboard, owns decisions and priorities. An operations lead directs the hands-on work, and only that group changes production, announcing each change before making it. A communications lead sends updates to stakeholders on a fixed cadence in a separate channel. A scribe keeps the timeline. Everyone without a role leaves or listens silently. The operating rule is mitigation before diagnosis: if a recent change correlates with the start and a rollback is safe, roll back first without waiting to understand why, and time-box any alternative. With those in place this incident is declared within five minutes, the rollback is decided by minute twenty-five and the outage is about forty minutes long. Then I would drill it, because none of this works the first time under stress.

### Mechanism from first principles

**Why forty people are slower than five.** With `n` participants in one conversation there are `n(n−1)/2` possible pairs: 780 for forty people, 10 for five. Every message interrupts everyone. Without a designated decision-maker a group falls back on consensus, and consensus under uncertainty waits for the most cautious person. Responsibility also diffuses: each of the forty assumes someone else is tracking what has been tried.

**Why concurrent changes are dangerous.** Diagnosis is an experiment: change one thing, observe. Three people changing three things at once makes every observation uninterpretable ("did the error rate drop because of my restart or your configuration change?"), and the changes can interact, turning one fault into two. Uncontrolled change during an incident is a common way for a one-hour outage to become three.

**Why mitigation comes first.** The cost of an outage grows with its duration. Diagnosis has unbounded duration; a rollback has a known, short one. Knowledge of the cause is valuable but not urgent, and most of the evidence (logs, metrics, the bad build) is still there after rollback. The asymmetry: rolling back when it was not the cause costs a few minutes; not rolling back when it was costs the rest of the outage.

**The timeline as it happened and as it should have.**

```
 minute   0        20                        80                              180
 actual   |---------|-------------------------|-------------------------------|
          detect    rollback identified       rollback finally agreed,        resolved
                    ...debated for 60 min...   but 3 conflicting changes
                                               must be untangled first

 minute   0    5     12      20    25      35      40          60
 target   |----|-----|-------|-----|-------|-------|-----------|
          page  SEV1  roles   roll- IC      roll-   impact      stand down;
                decl. filled  back  decides back    ended;      monitoring;
                IC    ops/    option "go"   done    verify      postmortem
                named comms/  raised                            scheduled
                      scribe
```

**The structure.** Adapted from the Incident Command System used by emergency services, as described in Google's SRE material and PagerDuty's public incident response documentation:

```
                      Incident Commander (decides, delegates, does not debug)
                     /               |                    \
        Operations lead       Communications lead        Scribe
        (directs hands-on     (status page, execs,       (timeline, decisions,
         work; only this       support, customers;        actions tried, open
         group changes prod)   fixed cadence)             questions)
              |
     Subject-matter experts, pulled in by name and released when done
```

### Diagnosis

Here "diagnosis" is the review of how the incident was handled, separate from the technical cause. Reconstruct the timeline from chat, call recording, deploy and audit logs, and measure:

| Interval | This incident | What it tells you |
|---|---|---|
| Start of impact to detection | ? | Alerting quality (O29, O30, O35) |
| Detection to declaration | none made | Whether people know how and when to declare |
| Declaration to IC assigned | never | Whether there is an on-call IC rota |
| First mention of rollback to decision | 60 min | Decision authority and the mitigation rule |
| Decision to executed | ? | Rollback tooling (O12) |
| Number of production changes, and by whom | 3 people, uncoordinated | Change control |
| Stakeholder questions in the working channel | many | Communications separation |

```bash
# Who changed production during the incident window? (Kubernetes audit log, example)
jq -r 'select(.verb|test("patch|update|delete|create"))
       | select(.objectRef.namespace=="checkout")
       | select(.requestReceivedTimestamp >= "2026-11-28T14:00:00Z" and .requestReceivedTimestamp <= "2026-11-28T17:00:00Z")
       | [.requestReceivedTimestamp, .user.username, .verb, .objectRef.resource, .objectRef.name] | @tsv' \
   /var/log/kubernetes/audit.log | sort
```

Add the deploy tool's history, feature-flag audit log and cloud audit trail. The output is the factual list of changes, which usually surprises the participants. Then interview: why did the person who saw the rollback option not act? Typical answers: "I was not sure I was allowed", "someone senior wanted to understand it first", "we were afraid of losing the evidence". Each answer points to a missing rule, not a personal failing (O39).

### Fix

**Immediate (this week).** Publish a one-page incident process, start an IC on-call rota drawn from trained senior engineers and managers, and add a declare command to chat that creates the channel, the call, the timeline document and pages the IC.

**Severity levels.**

| Level | Definition | Response |
|---|---|---|
| SEV1 | Critical user journey down or data at risk for many users | IC paged immediately; all roles filled; exec and status-page updates every 30 min |
| SEV2 | Major degradation or one segment down | IC paged; ops lead and comms; updates every 60 min |
| SEV3 | Minor impact, workaround exists | Owning team handles in hours; no IC |

When unsure, declare the higher level and downgrade. Anyone may declare.

**Role checklists.**

```text
INCIDENT COMMANDER
 [ ] State: "I am the Incident Commander." Name the ops lead, comms lead and scribe out loud.
 [ ] Establish impact and severity in one sentence. Confirm one working channel and one call.
 [ ] Ask first: "What changed? Can we roll back, fail over or turn it off?"  (mitigation before cause)
 [ ] For every proposed action: owner, expected effect, time-box. "Dana, roll back checkout to 4.17.
     Report in 5 minutes." Get explicit acknowledgement.
 [ ] Decide. Ask for objections once ("Any strong objection? ... Proceeding."), do not seek consensus.
 [ ] Every 15 min: summarise status, current hypothesis, next action, next check-in time.
 [ ] Keep the call clear: move side investigations to breakout rooms; dismiss people not needed.
 [ ] Hand over explicitly if relieved: "X is now Incident Commander." Declare the end; schedule the review.

OPERATIONS LEAD
 [ ] Direct the hands-on responders. Only people you assign change production.
 [ ] Every change is announced before execution and confirmed after: what, where, expected effect.
 [ ] One change at a time unless the IC agrees otherwise. Report results against the time-box.
 [ ] Request experts by name through the IC; release them when finished.

COMMUNICATIONS LEAD
 [ ] First update within 10 minutes of declaration, then on the stated cadence, even if "no change".
 [ ] Channels: status page, stakeholder channel, support. Never the working channel.
 [ ] Each update: impact, what we are doing, next update time. No speculation about cause.
 [ ] Field all inbound questions from executives and support; pass only decisions needed to the IC.

SCRIBE
 [ ] Timestamped log: observations, decisions and who made them, actions and results, open questions.
 [ ] Maintain the "tried so far" list visibly. Capture graphs and commands for the review.
```

**The mitigation rule, written down.**

```text
1. If a deploy, flag change or configuration change to the affected service occurred in the hour
   before impact began, and rollback is known to be safe, ROLL BACK FIRST. No approval beyond the
   Incident Commander is needed. Diagnosis continues afterwards.
2. If no change correlates, try generic mitigations in order of safety: shift traffic away from the
   failing zone or region, disable the failing feature, shed load, scale out, restart.
3. Any diagnostic activity that delays an available mitigation is time-boxed to 10 minutes.
4. Preserve evidence cheaply before mitigating where it takes under 2 minutes (thread dump, heap
   histogram, keep one bad instance out of rotation), never at the cost of delaying mitigation.
```

**Stakeholder update template.**

```text
[SEV1] Checkout failures — update 3, 14:45 UTC
Impact: about 60% of checkout attempts are failing since 14:05 UTC. Browsing is unaffected.
Status: we are rolling back this afternoon's release; rollback completes in about 10 minutes.
Next update: 15:15 UTC or sooner if status changes.   Incident Commander: <name>   Comms: <name>
```

**Tooling.** One command to declare; automatic channel, video call, timeline document and paging; a pinned "current status" message; role assignment recorded; read-only observer access. Datadog Incident Management, PagerDuty or an in-house chat bot all do this; the tool matters less than the practice.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Dedicated IC rota | A trained decision-maker within minutes | People and training; another on-call | Any organisation with regular SEV1/SEV2 incidents |
| On-call engineer acts as IC | No extra rota | The person best placed to fix it is busy coordinating | Small teams; SEV3 |
| Roll back first by rule | Shortest time to mitigate in the common case | Occasionally rolls back an innocent change; needs safe rollback | Default, where N−1 compatibility holds (O12) |
| Diagnose first | Certainty before acting; evidence intact | Outage lasts as long as the diagnosis | Only when rollback is unsafe or clearly irrelevant |
| Open incident call | Fast access to experts | Noise, conflicting actions | Never unmanaged; allow observers muted |
| Restricted call with observer channel | Clear command; transparency kept | People feel excluded; need a good comms lead | SEV1 |
| Change lock during incidents (deploy freeze for the affected area) | Stops unrelated change confusing the picture | Blocks other teams briefly | SEV1 on shared platforms |

### How the fix itself can fail

- **The IC starts debugging.** A senior engineer as IC drifts into the technical problem and coordination stops. Guard: the IC shares no screen and types no commands; if they are the only expert, they hand the IC role to someone else explicitly.
- **Seniority overrides command.** A director joins and starts directing. Guard: the written process says rank does not confer command; a leader who wants to direct must take over as IC explicitly, out loud.
- **Rollback by rule into an unsafe state.** The previous version cannot read new data (O10, O12). Guard: rollback safety is a property verified in the pipeline, and the rule says "known to be safe".
- **Process theatre for small incidents.** Full ceremony for a SEV3 teaches people to avoid declaring. Guard: scale roles to severity; one person may hold several roles in a small incident.
- **Comms cadence slips.** With no update for 40 minutes, executives return to the working channel. Guard: the comms lead sends "no change" updates on schedule; the IC checks at each summary.
- **The single channel becomes a bottleneck.** In a very large incident the IC cannot process everything. Guard: delegate; a deputy, separate workstreams each with a lead, and the IC keeping only decisions and priorities.
- **Fatigue.** After three or four hours judgement degrades. Guard: planned handovers for IC and ops lead, with a written status at each.

### Follow-ups

**1.** Incident Commander: the single decision-maker; sets priorities, assigns owners and time-boxes, keeps a shared picture, and does not do hands-on work. Operations (technical) lead: directs the responders who investigate and change production, and is the only route by which changes happen. Communications lead: owns all outward communication (status page, executives, support, customers) on a fixed cadence, and shields the responders from inbound questions; PagerDuty's model splits this into internal and customer liaisons. Scribe (or planning): keeps the timeline, the list of actions tried and the open questions, and tracks longer-running concerns such as handovers. Subject-matter experts join by request for a specific task and leave afterwards. In a small incident one person may hold two roles, but the IC role is always explicit and never combined with being the primary debugger.

**2.** Three controls. Authority: only the operations lead's assigned responders change production, and the IC approves any action with material risk. Visibility: every change is announced in the channel before it is made ("restarting checkout pods in zone b, expect a brief capacity dip") and its result reported, and the scribe logs it; this alone would have prevented the three conflicting changes. Serialisation: one change at a time by default, so each effect can be observed. Supporting this technically: a deploy lock on the affected services during a SEV1, break-glass access that is logged and announced automatically, and audit logs that make the list of changes reconstructible afterwards.

**3.** Mitigate first; understand later. The goal of the incident is to end user impact, and the cheapest path there is usually to undo the most recent change, move traffic away from the failing part, or turn a feature off, none of which require knowing the cause. The rule I would write: if a change correlates with the start and rollback is safe, roll back without debate, and time-box any diagnostic step that delays an available mitigation to ten minutes. Collect cheap evidence first only if it takes a couple of minutes. In this incident that rule turns a one-hour debate into a five-minute decision. The cause is established in the postmortem, with the logs and the bad build still available.

**4.** In two separate streams with different audiences. The working channel and call are for responders only, and carry observations, decisions and actions. Stakeholders get a separate channel and the status page, updated by the communications lead at a fixed cadence (every 30 minutes for a SEV1) with the same three elements each time: impact in user terms, what is being done, and when the next update will come. Updates go out even when nothing has changed, because silence is what draws executives into the working channel. Executives who need to make a business decision (for example, to take the site into maintenance mode) are brought in by the IC with a specific question. Customer-facing wording avoids speculation about cause and never names individuals.

**5.** By practice, since reading a document does not produce the behaviour under stress. Formal IC training with shadowing: a new IC observes two incidents, then leads with an experienced deputy. Regular tabletop exercises in the "Wheel of Misfortune" style: a past incident is replayed with one person as game master feeding symptoms and the on-call engineer and IC responding. Game days with real fault injection in a controlled environment, which also test alerts, runbooks and rollback (N24, O30). Low-stakes repetition: run SEV3 incidents with the roles named, so the vocabulary is habitual. And a short review of incident handling in every postmortem (time to declare, to assign an IC, to decide), so the process itself improves.

### What a weak answer misses

- It names an incident commander and nothing else: no change control, no communications separation, no scribe.
- It does not state the mitigation-first rule or who has the authority to roll back without consensus.
- It lets the most senior person present take over implicitly.
- It has no fixed update cadence, so stakeholders keep interrupting.
- It treats the process as a document, with no drills, rota or review of the handling itself.

Related: O12 (rollback under pressure), O29 and O30 (detection), O36 (pre-agreed abort criteria for launches), O39 (the review afterwards), N24, N36.

---

## O39 — "Root cause: human error"

### The 60-second answer

"Human error" is where the investigation should start, not where it should end. An engineer ran a command against production instead of staging for the third time this year, which tells me the system makes that mistake easy and its consequences large; the same thing will happen to the next engineer, however careful or retrained. The useful questions are about conditions. Why did production and staging look the same at the moment of action? Why did the same credentials work on both? Why did a destructive command run without a preview or a confirmation naming the target? Why did it take so long to notice and recover? The fixes that work remove or guard the hazard: separate credentials per environment, least privilege with just-in-time elevation for production writes, confirmation that requires typing the environment name, dry-run by default, visible environment cues, and fast restore. "Be more careful" changes nothing, cannot be verified, and makes people hide the next mistake. The second failure is that 85 of 120 action items are open, so the organisation is writing postmortems and not learning from them. I would cut the number of actions per incident, give each an owner, a priority and a date, track them where other work is tracked, report completion at leadership level, and review themes across incidents quarterly.

### Mechanism from first principles

**Why a person is never the whole cause.** For an incident to happen, a hazard has to pass through every defence. The engineer's action was the last event, not the only one:

```
 hazard: destructive command aimed at the wrong environment
   |
   v   defence 1: environments distinguishable?        NO  (same prompt, same tool, same host naming)
   v   defence 2: credentials differ per environment?  NO  (one role works everywhere)
   v   defence 3: write access needs elevation?        NO  (standing admin rights)
   v   defence 4: tool previews or asks to confirm?    NO  (runs immediately)
   v   defence 5: blast radius limited?                NO  (whole table / whole namespace)
   v   defence 6: fast detection and restore?          NO  (noticed by users; restore took hours)
   v
 outage.  "Be more careful" strengthens none of these six.
```

Sidney Dekker's distinction (in "The Field Guide to Understanding 'Human Error'") is between the old view, in which human error causes failure, and the view that error is a symptom of trouble deeper in the system. People do what makes sense to them at the time, given what they could see, their goals and the pressure they were under. If the action made sense to one competent engineer, it will make sense to another.

**The base-rate argument.** Assume 200 engineers each run 10 environment-targeted commands a working day: 2,000 a day, about 500,000 a year. Three wrong-environment incidents a year is an error rate of 6 in a million. No amount of training moves a human error rate from six per million to zero; skilled people in good conditions slip more often than that. The only way to reduce the incident count is to make the slip impossible, harmless or immediately visible. That is arithmetic, not kindness.

**Why blame makes the next incident worse.** If reporting a mistake leads to punishment or retraining, people stop reporting near-misses, give guarded accounts in reviews, and the organisation loses its cheapest source of information about hazards. Blameless does not mean unaccountable: people are accountable for giving a full account and for helping to fix the system. John Allspaw's "Blameless PostMortems and a Just Culture" makes this the working definition.

**Why 85 of 120 are open.** Typical causes: too many actions per review (a list of twelve, of which two matter); vague wording with no completion test ("improve monitoring"); no single owner; no priority, so they lose to feature work every sprint; tracked in a document instead of the team's backlog; and nobody looking at the aggregate. An open action item is a known hazard the organisation has chosen to keep.

**The hierarchy of controls.** Borrowed from safety engineering, strongest first:

| Level | Control | Example for this incident |
|---|---|---|
| 1 Eliminate | Remove the need for the risky action | Data fixes run through a reviewed pipeline, not a shell |
| 2 Substitute / isolate | Make the wrong target unreachable | Separate accounts and credentials per environment; no standing production write access |
| 3 Engineering guard | Make the action safe by construction | Dry-run default; confirmation with environment name; row-count limit; soft delete |
| 4 Detect and recover | Limit the impact | Alert on mass deletes; point-in-time restore rehearsed |
| 5 Administrative | Rules, checklists, peer review | Two-person rule for production writes |
| 6 Vigilance | "Be careful", training | What the postmortem chose |

### Diagnosis

1. **Read the three postmortems side by side.** Same tool? Same kind of command? Same time pressure? Same missing defence? Recurrence of a pattern is the finding the individual reviews missed.
2. **Interview for context, not for fault.** Ask "what did you see?", "what were you trying to do?", "what did you expect to happen?", "what made this the reasonable thing to do?". Avoid "why didn't you…", which presumes the answer.
3. **Reproduce the conditions.** Sit at the same terminal. How does one tell staging from production? Often the only difference is one word in a long context name.

```bash
kubectl config get-contexts          # how similar are the names? which is current?
aws sts get-caller-identity          # does one identity reach both accounts?
psql "$DATABASE_URL" -c '\conninfo'  # is the target obvious before a statement runs?
```

4. **Check access as it is, not as documented.** Who holds standing write access to production? How many used it in the last 90 days?

```sql
-- PostgreSQL: roles with write privileges on production tables
SELECT grantee, table_schema, table_name, string_agg(privilege_type, ',') AS privileges
FROM   information_schema.role_table_grants
WHERE  privilege_type IN ('INSERT','UPDATE','DELETE','TRUNCATE')
  AND  table_schema NOT IN ('pg_catalog','information_schema')
GROUP  BY 1,2,3 ORDER BY 1;
```

5. **Audit the action items.** Classify all 120 by control level (table above), priority, owner, age and status.

```sql
SELECT control_level, priority,
       count(*)                                         AS total,
       count(*) FILTER (WHERE status <> 'DONE')         AS open,
       round(avg(current_date - created_on) FILTER (WHERE status <> 'DONE')) AS avg_open_age_days
FROM   postmortem_action
GROUP  BY 1, 2 ORDER BY 1, 2;
```

The usual result: most actions are at levels 5 and 6, most open ones have no owner or date, and the few level 2 and 3 items are the oldest because they need real engineering.

### Fix

**Immediate.** Reopen this postmortem. Replace "be more careful" with engineering controls. Triage the 85 open items in one session: close those that are obsolete or would not be funded (recording the accepted risk), merge duplicates, and give the remainder an owner, priority and date. A list of 85 is ignored; a list of 15 can be finished.

**Guard 1: separate credentials and no standing production write access.** Staging credentials cannot reach production because they belong to a different account or role, and production writes need a time-limited, logged elevation.

```sql
-- PostgreSQL: day-to-day production role can only read
CREATE ROLE eng_readonly NOLOGIN;
GRANT USAGE ON SCHEMA app TO eng_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO eng_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO eng_readonly;

-- Write access is a separate role, granted for a limited time by the access tool and then revoked
CREATE ROLE eng_breakglass NOLOGIN;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO eng_breakglass;
-- GRANT eng_breakglass TO alice;  ...  REVOKE eng_breakglass FROM alice;   (automated, logged, announced)
```

**Guard 2: the tool states the target and asks for it by name before changing anything.**

```bash
#!/usr/bin/env bash
# kubectl wrapper: read-only verbs pass; anything else against a production context needs typed confirmation
set -euo pipefail
ctx="$(kubectl config current-context)"
case "${1:-}" in
  get|describe|logs|top|explain|diff|version|config|api-resources) exec kubectl "$@" ;;
esac
if [[ "$ctx" == *prod* ]]; then
  printf '\n  CONTEXT: %s  (PRODUCTION)\n  COMMAND: kubectl %s\n\n' "$ctx" "$*" >&2
  printf '  Type the context name to continue: ' >&2
  read -r answer
  [[ "$answer" == "$ctx" ]] || { echo "Aborted: confirmation did not match." >&2; exit 1; }
fi
exec kubectl "$@"
```

A yes/no prompt is answered by reflex; typing the environment name forces the operator to read it. The wrapper is a convenience, not a security control: the access model in Guard 1 is what actually prevents the action.

**Guard 3: dry-run by default and bounded blast radius in operational scripts.**

```java
// Data-fix runner: prints what it would do unless --apply is given; refuses unexpectedly large changes
int affected = jdbc.queryForObject("SELECT count(*) FROM orders WHERE " + predicate, Integer.class);
log.info("env={} target={} rows_matching={} mode={}", env, jdbcUrlHost, affected, apply ? "APPLY" : "DRY-RUN");
if (!apply) return;
if (affected > maxRows) throw new IllegalStateException(
        "Refusing: " + affected + " rows exceeds --max-rows=" + maxRows);
```

**Guard 4: detect and recover.** A monitor on abnormal delete or update volume per table; point-in-time recovery tested on a schedule with the measured restore time published; soft deletes with delayed purge for critical tables.

**The postmortem process.**

```text
POSTMORTEM TEMPLATE (blameless)
1. Summary and impact: who was affected, how, for how long; error budget consumed.
2. Timeline: detection, declaration, decisions, mitigation (from the scribe's log).
3. What made the triggering action reasonable at the time? (context, cues, pressure)
4. Contributing conditions: which defences were absent or failed, and why.
5. What went well, and where we were lucky.
6. Detection and response: how was it found; what slowed mitigation.
7. Actions: at most 5. Each has: owner (a person), priority, due date, control level,
   and a completion test ("staging credentials are rejected by the production API: verified by test X").
8. Has this class of incident happened before? Links to earlier reviews.

ACTION PRIORITIES AND DEADLINES
 P0  removes or guards the hazard that caused a SEV1/SEV2: due in 2 weeks; tracked by the director
 P1  reduces impact or improves detection: due in 6 weeks
 P2  improvement: goes to the team backlog and competes normally, or is explicitly declined
```

**Rollout.** Month 1: new template, facilitator training for a handful of senior engineers, triage of open items. Month 2: actions live in the teams' issue tracker with a label; a dashboard of open P0/P1 by team and age; monthly review at the engineering leadership meeting. Quarter end: first cross-incident themes review.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Training and reminders | Cheap, quick to announce | No measurable effect on slips; decays; implies blame | As a complement only, for genuine knowledge gaps |
| Typed confirmation and visual cues | Catches many slips; a day's work | Habituation over time; bypassable | Immediately, as a first layer |
| Separate credentials and accounts per environment | Makes the cross-environment mistake impossible | Migration effort; more identity plumbing | Always; the main fix here |
| Just-in-time, time-limited production write access | Shrinks exposure to minutes; produces an audit trail | Friction in emergencies; the elevation path must be highly available | Production data stores and control planes |
| Two-person approval for production writes | Second pair of eyes | Slower; rubber-stamping risk; hard at 3 a.m. | Irreversible, high-impact operations |
| Automate the operation behind a reviewed pipeline | Removes the manual step | Engineering time; automation can err at scale | Recurring operations |
| Few, prioritised actions | They get done | Some valid ideas are consciously dropped | Always |
| Exhaustive action lists | Feels thorough | Completion collapses, as in the scenario | Never |

### How the fix itself can fail

- **Confirmation fatigue.** If every command prompts, people type the name without reading. Guard: prompt only for mutating commands in production, and rely on access controls as the real barrier.
- **Break-glass path unavailable in an incident.** The elevation tool depends on the system that is down. Guard: an offline emergency path, tested in game days, heavily logged (O38).
- **Guardrails bypassed with shared credentials.** A team keeps an old admin key "for emergencies". Guard: rotate and remove; alert on use of legacy principals.
- **Blameless becomes consequence-free.** Reviews that avoid naming any decision produce vague findings. Guard: describe actions and decisions precisely, by role; accountability is for the account and the fix.
- **Action tracking becomes theatre.** Items are closed by rewording, or due dates are moved every month. Guard: completion tests, and leadership review of items whose date has moved more than once.
- **Fixing the last incident only.** Three guards for `kubectl` while the same hazard exists in the database console and the cloud console. Guard: state the hazard class in the review and sweep for it.

### Follow-ups

**1.** Because it explains nothing and prevents nothing. It is true of almost every incident that a person did something, and equally true that the system allowed it, did not warn, and turned it into an outage. Stopping at the person ignores everything that can be changed with reliable effect. It is also not falsifiable as a fix: there is no test for "more careful". Three similar incidents in a year, presumably by different people, is the empirical refutation. The useful statement of cause is in terms of conditions: production and staging were indistinguishable at the point of action, one credential served both, and the tool executed destructive commands without preview. Each of those has an engineering remedy.

**2.** It looks for how the event made sense locally: what the person knew and saw, what goal and what pressure they had, what the tools showed them. It looks for the defences that were missing or failed, and for the latent conditions that had existed for months (shared credentials, similar names) waiting for a trigger. It looks at detection and recovery: why impact lasted as long as it did. It asks what went well and where luck played a part, since luck is an unreliable control. And it asks whether this is a recurrence. It deliberately does not look for who to blame, and it avoids counterfactuals ("should have", "failed to") because they describe a reality that did not exist for the person at the time.

**3.** It changes the system, not the people: it sits as high in the hierarchy of controls as is affordable. It is specific and testable: "production API rejects staging credentials, verified by an automated test" as against "improve access controls". It has one named owner, a priority and a date. It is proportionate: sized to the risk and small enough to be finished. It is tracked where the owner's other work is tracked. And there are few of them: three to five per incident, with at least one P0 for a serious incident, as in the SRE Workbook's example policy. I would also record ideas that were considered and declined, so the decision not to do something is explicit.

**4.** Make them visible, prioritised and somebody's job. Actions go into the owning team's normal backlog with a label, not into a document. P0 items have a two-week deadline and are reviewed by the director; overdue P0s are escalated the way an SLO breach would be. An aggregate view (open items by team, priority and age) is reviewed monthly by engineering leadership, with one number to watch: P0 and P1 completed within their deadline. Link it to the error budget policy (O36): repeated incidents of one class make the associated actions mandatory planning items. And reduce the inflow by limiting actions per review; 85 open out of 120 is partly a creation problem.

**5.** By treating postmortems as a data set. Tag each with contributing factors (configuration change, access model, missing alert, dependency, capacity, rollback failure), detection method, time to detect and time to mitigate. Quarterly, a small group reads all of them together and reports themes: for example "40% of incidents involved a manual production change", which justifies a platform investment no single review could. Publish reviews openly and searchably; run a regular reading session where teams present one; reuse real incidents as training scenarios (O38). Collect near-misses with the same template in a lighter form. And feed themes into standards: if three incidents involve wrong-environment actions, the paved path changes for everyone (O40).

### What a weak answer misses

- It replaces "human error" with "process error" and still proposes training, checklists or a stern reminder.
- It adds a yes/no confirmation prompt and stops, leaving shared credentials in place.
- It ignores the 85 open actions, or proposes "follow up harder" without changing how actions are created and tracked.
- It confuses blameless with unaccountable, or cannot say what people are accountable for.
- It treats each incident alone and never asks why the third occurrence was not prevented by the first review.

Related: O38 (incident handling), O36 (policy link to postmortems), O05 (credential scoping in CI), O14 (delivery practices), C13 and C14 (access and credentials), D40.

---

## O40 — Your first ninety days: observability for 300 services

### The 60-second answer

With two engineers and no mandate I cannot fix 300 services, so I will not try. I pick the outcomes leadership already cares about: time to detect, time to recover and the bill. I would spend the first three weeks measuring them properly and finding out where the pain and the money are concentrated. They always are concentrated: a couple of dozen services carry most of the revenue-critical journeys and most incidents, and a handful of metrics and log streams carry most of the cost. Then I build one paved path: a Spring Boot starter that sets the standard tags, the JSON log format with trace identifiers and the default metrics; and a Terraform module that gives a service its SLOs, burn-rate alerts and dashboard from five lines of input. I prove it on three to five critical services with willing teams, including one visible win in an incident or a game day. In parallel I take the cheapest cost savings and show them, because savings buy credibility and budget. From day sixty I scale by pull, not push: a scorecard per service and team, cost shown per owner, upgrade pull requests generated automatically, and the standard built into new-service templates. I standardise the interface (tags, log schema, SLO definition, alert routing) and leave everything else to teams. I deliberately do not start a tool migration, mandate dashboards, or chase 100% coverage.

### Mechanism from first principles

**Why a mandate would not work even if I had one.** 300 services with two engineers over 90 days is about 120 engineer-days, or 0.4 days per service. Anything that requires my team to touch each service fails on arithmetic. The work has to be done by the service teams, and they will only do it if the standard way is easier than their current way. The strategy is therefore a product strategy: build something teams choose, then make it the default.

**Why the problems are connected.**

```
 three log formats, inconsistent names -----> cannot correlate signals -----> slow diagnosis (MTTR)
 12% of services have an SLO ------------> alerts on causes, not symptoms --> noise + misses (MTTD 35 min)
 dashboards nobody trusts ----------------> people look at raw logs --------> more logs indexed
 no owner sees their cost ----------------> unbounded tags, debug logs -----> bill +60% a year
                                    all four share one root:
                 telemetry is produced per team by hand, with no default and no feedback
```

One default, delivered as code, addresses all four. That is why the paved path is the centre of the plan and not one initiative among several.

**The numbers.**

- 12% of 300 is 36 services with an SLO. The goal is not 300; it is every tier-1 service. If tier 1 is about 25 services, that is roughly 8% of the estate carrying the critical journeys.
- A bill growing 60% a year doubles in about 18 months (1.6^1.5 ≈ 2.0). If engineering headcount or traffic grows 20% a year, cost per unit of traffic is rising by a third annually; that is the figure that gets a finance sponsor.
- A mean time to detect (MTTD) of 35 minutes means that for a 99.9% objective (43.2 minutes a month) one incident uses 81% of the budget before anyone has looked. Burn-rate alerts on a real SLO detect a 10% error rate in under 9 minutes and a total outage in about a minute (O35). Detection is where the largest, cheapest gain is.
- Cost concentration: in most estates a few metrics with unbounded tags and a few verbose log streams account for most of the spend (O24). Finding the top ten is a few days' work.

**Sequencing so each step funds the next.** Cost savings in month one create goodwill and possibly budget. A detection win on a tier-1 service in month two creates demand from other teams. Scorecards in month three turn demand into visible progress. A mandate, if it ever comes, arrives after most teams have adopted voluntarily, to bring in the remainder.

### Diagnosis

Days 1 to 20: assess, with data first and conversations second.

1. **Outcome baseline from the incident history.** For the last 6 to 12 months of incidents: how was each detected (alert, customer, luck), time to detect, time to mitigate, and which signal would have caught it sooner.

```sql
SELECT detected_by,
       count(*)                                                                    AS incidents,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM detected_at - impact_start)/60)  AS p50_ttd_min,
       percentile_cont(0.9) WITHIN GROUP (ORDER BY extract(epoch FROM detected_at - impact_start)/60)  AS p90_ttd_min,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM mitigated_at - detected_at)/60)  AS p50_ttm_min
FROM   incident
WHERE  severity IN ('SEV1','SEV2') AND impact_start >= now() - interval '12 months'
GROUP  BY detected_by
ORDER  BY incidents DESC;
```

If 40% were detected by customers, that is the headline. A mean of 35 minutes usually hides a median of 8 and a tail of several hours; the tail is the target.

2. **Cost breakdown** by product (metrics, logs, traces), then by service and team, then the top ten contributors of each. Datadog exposes usage as `datadog.estimated_usage.*` metrics and in usage attribution reports (verify which are available on your plan).
3. **Service inventory and tiering.** Which services are on the critical journeys; who owns each. If ownership is unknown for a third of them, that is finding number one, since alerts and scorecards need an owner to land on.
4. **Coverage sample.** For 20 services across tiers, check by script: standard tags present, logs structured and carrying trace identifiers, an SLO, alerts with an owner and a runbook, a dashboard opened in the last 30 days.
5. **On-call interviews.** Ten engineers, three questions: what do you open first in an incident, what do you not trust, what wasted your time last time. This finds the dashboards nobody trusts and why.
6. **Alert load.** Pages per week per rotation and the actionable fraction (O29).

Output on day 20: a two-page document with the baseline, the three biggest problems with evidence, and the 90-day plan with measurable targets.

### Fix

**The 90-day plan.**

| Days | Work | Evidence of progress |
|---|---|---|
| 1–20 | Assessment above; tier the services; find 3–5 partner teams on tier-1 services; agree targets with a sponsor | Baseline published: MTTD by detection source, cost by owner, coverage |
| 15–40 | Cost quick wins: remove the worst unbounded tags, turn off stray debug logging, exclude and archive bulk access logs (O24) | Run-rate reduction, stated in currency |
| 20–50 | Paved path v1: starter library plus Terraform service module; adopt on the partner services; SLOs and burn-rate alerts live | Partner services at scorecard "gold"; one game day showing detection in minutes |
| 45–70 | Templates: new services get the starter by default; automated upgrade pull requests for existing ones; one-page adoption guide | Adoption without my team's hands: count of services on the starter |
| 60–90 | Scorecards per service and team; cost per owner on the team's dashboard; monthly review with engineering leadership; propose the tier-1 policy | Tier-1 SLO coverage; MTTD for tier-1; cost growth trend; ask for mandate on the remainder if needed |

**The paved path, part 1: a Spring Boot starter.** Adding one dependency gives a service the standard tags, log format and guards.

```java
@AutoConfiguration
public class PlatformObservabilityAutoConfiguration {

    @Bean
    MeterRegistryCustomizer<MeterRegistry> standardTags(Environment env) {
        String service = env.getProperty("DD_SERVICE", env.getProperty("spring.application.name", "unknown"));
        return registry -> registry.config().commonTags(
                "service", service,
                "env",     env.getProperty("DD_ENV", "local"),
                "version", env.getProperty("DD_VERSION", "dev"),
                "team",    env.getProperty("PLATFORM_TEAM", "unowned"));
    }

    @Bean
    MeterFilter customMetricCardinalityGuard() {
        // any custom meter under "app." may have at most 100 distinct values of any single guarded tag
        return MeterFilter.maximumAllowableTags("app.", "reason", 100, MeterFilter.deny());
    }
}
```

Registered in `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`. The starter also ships a Logback configuration that writes JSON with the trace and span identifiers the tracer puts in the logging context (O26), sensible defaults for percentile histograms on `http.server.requests`, and a pinned, tested tracer agent version (O27). The package of `MeterRegistryCustomizer` differs between Spring Boot major versions; check yours.

**The paved path, part 2: a Terraform module per service.**

```hcl
module "checkout_observability" {
  source  = "git::https://git.example.com/platform/terraform-datadog-service.git?ref=v1.4.0"

  service          = "checkout"
  team             = "checkout"
  tier             = 1
  pagerduty_handle = "@pagerduty-checkout"

  slos = {
    availability = { target = 99.9, good = "result:good",                 total = "!result:client_error" }
    latency      = { target = 99.0, good = "result:good,speed:within_2s", total = "!result:client_error" }
  }
}
# The module creates: the datadog_service_level_objective resources, the fast / sustained / slow
# burn-rate monitors and the budget-consumed monitor (O35), a standard dashboard, and tags everything
# with service, team and tier so scorecards and cost reports can group by owner.
```

A team's whole contribution is this block and the counter that feeds it. Dashboards and alerts then exist as code, are reviewed like code, and are identical in shape across services, which is what makes them trusted.

**Scorecard (in Datadog's Software Catalog scorecards, Backstage, Cortex or OpsLevel).**

| Level | Requirements |
|---|---|
| Bronze | Owner and on-call registered; `service`, `env`, `version` tags on metrics, traces and logs |
| Silver | Structured logs with trace identifiers; standard dashboard; every paging alert has a runbook |
| Gold | SLO defined on a user-facing indicator; burn-rate alerts; synthetic check for public endpoints; no unbounded-cardinality metrics |

Targets for day 90: all tier-1 services at silver and half at gold; tier-1 SLO coverage from whatever it is today to above 80%; MTTD for tier-1 SEV1/SEV2 incidents under 10 minutes; cost growth flattened with a named saving.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Paved path, voluntary first (recommended) | Adoption that sticks; the platform must be good to be chosen | Slower start; a long tail that never opts in | No mandate, small team |
| Top-down mandate from day one | Fast nominal coverage | Box-ticking SLOs and dashboards; resentment; my two engineers become the bottleneck | Only after the path is proven, for the remainder |
| Central team instruments services for teams | Consistent quality | Does not scale past a few services; teams do not own the result | The three to five pilots only |
| Start with cost | Quick, measurable, funds the rest | Risk of being seen as the team that takes telemetry away | In parallel from week three, never alone |
| Start with SLOs for every service | Coverage number rises | Low-value SLOs on internal services; alert noise | Not at first; tier 1 only |
| Migrate tooling (new vendor, OpenTelemetry everywhere) | Possible long-term savings and portability | Consumes the whole 90 days and all credibility with no outcome change | Not in this window (O27) |
| Scorecards public from the start | Visible progress; mild competition | Gaming, if tied to performance reviews (O21) | Public, but as a team-owned diagnostic |

### How the fix itself can fail

- **The starter breaks services.** A shared library with a bug is a fleet-wide incident (O04, O27). Guard: semantic versions, canary consumers, opt-in upgrades through automated pull requests, and the ability to disable each feature by property.
- **Scorecards get gamed.** A team defines an SLO on a health-check endpoint to reach gold. Guard: gold requires the SLO to be reviewed against the user journey; tier-1 SLOs are reviewed with product (O34); never tie the scorecard to pay.
- **Cost cuts remove something needed in the next incident.** Guard: archive before dropping, cut indexing before ingestion, and agree each change with the owning team (O24).
- **The pilot does not generalise.** Three friendly teams on modern Spring Boot adopt easily; the estate also has older stacks. Guard: choose one awkward pilot deliberately, and define the standard as an interface (tag names, log fields) that non-Java services can meet without the starter.
- **No sponsor.** Without a leader who reviews the numbers monthly, the work stalls at the enthusiastic 20%. Guard: secure a sponsor in the first three weeks with the baseline document, and bring them results on a fixed date.
- **The platform team becomes a ticket queue.** Requests for custom dashboards consume both engineers. Guard: self-service module, office hours, and saying no to bespoke work.

### Follow-ups

**1.** Outcomes first, then where they concentrate. From the incident record: how incidents were detected, time to detect and to mitigate, and what slowed diagnosis. From billing and usage: cost by product, service and owner, and the top contributors. From an inventory: which services are tier 1 and who owns them. From a scripted sample: coverage of tags, structured logs, SLOs and owned alerts. From on-call engineers: what they trust and what they open first. I would use existing data and scripts over surveys, time-box it to three weeks, and publish the baseline, since the baseline is what later progress is measured against and it is usually the first time anyone has seen these numbers together.

**2.** Standardise the interfaces that make signals joinable and ownable: the tag names and values for service, environment, version and team; the log schema including trace identifiers; how an SLO is defined and reviewed for tier-1 services; alert routing, severity names and the requirement for an owner and a runbook; and bounds on metric cardinality. Leave to teams: which additional metrics and dashboards they build, their thresholds for cause-level alerts, their SLO targets within the review process, and their choice of language and framework as long as the interface is met. The test is whether a difference between teams costs anyone else something. Tag names do; dashboard layout does not.

**3.** By making the standard the path of least effort and by showing a result people want. One dependency and one Terraform block must give a team more than they have now, in under an hour. Work with teams that are already in pain (a recent bad incident, a noisy pager) and solve their problem with the standard tooling. Publicise the result in their words: "we found it in four minutes". Put the standard into service templates so new services have it without deciding. Send automated pull requests so adoption is a review, not a project. Show each team its own cost and scorecard, which creates pull without an instruction. Ask for a mandate last, and only for tier 1.

**4.** With a small set of outcome measures and a small set of adoption measures, reported monthly against the day-20 baseline. Outcomes: time to detect and time to mitigate for tier-1 SEV1/SEV2 incidents, the share of incidents detected by alerts as against customers, pages per on-call shift and the actionable fraction, and telemetry cost in absolute terms and per unit of traffic. Adoption: tier-1 services with a reviewed SLO, services on the starter, scorecard levels by team. DORA measures (deployment frequency, lead time, change failure rate, time to restore) are useful context where the organisation already tracks them. I would be honest that incident counts are small numbers: one quarter proves little about MTTD, so I would back the trend with game-day detection times.

**5.** I do not migrate vendors or rewrite instrumentation to OpenTelemetry in this window (O27). I do not try to cover all 300 services, or require SLOs for internal tier-3 services. I do not build bespoke dashboards for teams, or take over anyone's on-call. I do not rank teams or attach scorecards to performance reviews (O21). I do not unify the three logging formats by rewriting applications; new code gets the standard through the starter and the old formats are normalised in the log pipeline until they age out. I do not cut telemetry cost by blanket sampling without the owning team. And I do not write a strategy document longer than two pages before something works in production.

### What a weak answer misses

- It plans to roll a standard out to 300 services without doing the arithmetic on two engineers.
- It leads with tools and coverage instead of detection time, recovery time and cost.
- It has no answer to "no mandate" other than asking for one.
- It treats cost as a separate project when it is the fastest source of credibility and funding.
- It does not say what it will refuse to do.

Related: O24 (cost), O26 (correlation and tagging), O27 (agent and OpenTelemetry), O29 (alert load), O34 and O35 (SLOs and alerts), O21 (metrics as targets), O04 (shared library lifecycle), O14 (delivery metrics).
