# 06 — Answers, Part 3: CI/CD, Code Quality & Observability (O21–O30)

Staff-level reference answers for `06-cicd-quality-observability-questions.md`. Question IDs and follow-up numbers match the question sheet.

Datadog product names, defaults and billing rules change often. Everything quoted here was checked against docs.datadoghq.com at the time of writing; re-check defaults for your Agent and tracer versions, and treat every billing statement as "at the time of writing".

---

## O21 — Ranking teams by technical-debt days

### The 60-second answer

The dashboard did exactly what it was built to do: it rewarded a lower number, and the cheapest way to lower the number is to change what is counted, not to change the code. That is Goodhart's law (a measure that becomes a target stops being a good measure) and Campbell's law (the more a quantitative indicator is used for social decisions, the more it is corrupted and the more it corrupts the process it monitors). I would tell the director three things. First, stop the ranking and remove the link to performance reviews today, because every further week destroys more of the data: bulk-resolved issues, exclusions and disabled rules are now hiding real defects. Second, restore the instrument: audit and revert the configuration changes, move quality profiles, gates and exclusions under change control, and make gate overrides visible, justified and expiring. Third, change what is measured and who it is for: tool metrics (new-code gate status, hotspots, complexity in frequently changed files) become diagnostics owned by each team, and leadership looks at outcomes (the four DORA delivery metrics, escaped defects, incident and on-call load) and at whether teams are spending agreed capacity on the debt that actually slows them down. Debt is prioritised by interest paid (churn multiplied by complexity, defect density, incident history), not by SonarQube's principal estimate.

### Mechanism from first principles

**What "technical-debt days" is.** SonarQube's technical debt is a remediation-effort estimate. Each rule carries a remediation function (a constant, or a linear function of something such as the number of branches over the threshold), expressed in minutes. The debt of a project is the sum over all open maintainability issues ("code smells") of the rule's estimate, converted to days at eight hours per day. The derived Technical Debt Ratio is

```
debt ratio = remediation cost / development cost
development cost = lines of code x cost to develop one line (30 minutes by default)
Maintainability rating: A <= 5%, B 6-10%, C 11-20%, D 21-50%, E > 50%
```

So the figure is: (number of open issues of each rule) x (a fixed guess per rule). It contains no information about whether the code is ever changed, whether it has ever failed, how critical the path is, or whether the "fix" would be risky. It is an estimate of principal with no notion of interest.

**The inputs are all under the control of the people being ranked.** Four cheap levers move the number without touching behaviour:

```
debt = SUM over open issues ( rule estimate )
          |        |               |
          |        |               +-- (3) disable or downgrade the rule in the quality profile
          |        +-- (2) resolve as False Positive / Won't Fix ("Accepted" in recent versions)
          +-- (1) exclude files: sonar.exclusions, sonar.issue.ignore.*, sonar.coverage.exclusions
     (4) change the scope: analyse fewer modules, or split the project
```

A real refactoring of a 2,000-line class costs days and carries regression risk; adding one glob to `sonar.exclusions` costs one minute and removes the same number of "debt days". When pay or status depends on the number, rational people choose the one-minute option. A 40% fall in one quarter on a mature codebase is itself the evidence: real debt does not move that fast.

**Why ranking makes it worse than a target.** A ranking is zero-sum. Team A's position improves when team B's number gets worse, so it removes any incentive to share fixes, and it compares incomparable things: a ten-year-old billing monolith against a six-month-old service, 400,000 lines against 8,000. The teams with the hardest, most valuable legacy code rank last by construction.

**Why overrides complete the damage.** A quality gate that administrators switch off when a release is late teaches everyone that the gate is a negotiable formality. The gate then fails in both directions: it blocks when nothing is at stake and yields when something is.

**The collateral damage is in the data.** After a quarter of gaming, the SonarQube database no longer describes the code. A genuine bug marked Won't Fix is invisible on every future dashboard (compare O19, where a real SQL injection sat among bulk-dismissed findings). Restoring trust in the instrument is a prerequisite for any further use of it.

### Diagnosis

Gather evidence before the conversation; the director needs to see that the 40% is an artefact.

1. **Decompose the fall.** For each project, compare issue counts by status over the quarter. The Web API (authenticate with a user token):

```bash
# Issues closed by code change vs by dismissal (parameter names differ by version:
# 'resolutions=FALSE-POSITIVE,WONTFIX' on older servers, 'issueStatuses=ACCEPTED,FALSE_POSITIVE' on 10.4+)
curl -s -u "$SONAR_TOKEN:" \
  "$SONAR_URL/api/issues/search?componentKeys=billing&issueStatuses=ACCEPTED,FALSE_POSITIVE&ps=1&facets=author,assignees" \
  | jq '.total, .facets'

curl -s -u "$SONAR_TOKEN:" \
  "$SONAR_URL/api/issues/search?componentKeys=billing&issueStatuses=FIXED&createdAfter=2026-08-01&ps=1" | jq '.total'
```

   A project whose debt fell by 300 days with 40 issues fixed and 2,900 dismissed has answered the question.

2. **Find rule changes.** Quality profiles keep a changelog:

```bash
curl -s -u "$SONAR_TOKEN:" \
  "$SONAR_URL/api/qualityprofiles/changelog?qualityProfile=Company%20Java&language=java&since=2026-08-01" \
  | jq -r '.events[] | [.date, .authorName, .action, .ruleKey] | @tsv'
# 2026-09-14T10:02  j.doe  DEACTIVATED  java:S3776   (cognitive complexity)
```

   Also list projects that were moved to a custom, weaker profile or gate (`api/qualityprofiles/search`, `api/qualitygates/search?gateName=...`).

3. **Find exclusions.** Exclusions live in two places: the repository (`sonar-project.properties`, `pom.xml`, `build.gradle`) and the server's project settings. `git log -p -S'sonar.exclusions' --since=2026-08-01` across repositories finds the first; `api/settings/values?component=<key>&keys=sonar.exclusions,sonar.coverage.exclusions,sonar.issue.ignore.multicriteria` finds the second. Compare lines of code analysed (`ncloc`) with lines in the repository (`cloc`); a drop in `ncloc` with no deletion in git is an exclusion.

4. **Find gate overrides.** If the gate is enforced in the pipeline, overrides show as merges whose analysis has `api/qualitygates/project_status` = `ERROR`, or as pipeline parameters such as `skipSonar=true` in Jenkins build history. On Enterprise edition and above, the audit log (Administration > Audit logs; deleted monthly by default, so raise the housekeeping setting) records permission and configuration changes; verify for your version exactly which events it covers.

5. **Check outcomes.** Over the same quarter: change failure rate, escaped defects, incident count, lead time. If debt "fell" 40% and none of these moved, the measure is disconnected from what the organisation cares about. That is the slide that persuades.

### Fix

**Immediately (this week).**

- Take the ranking down and decouple it from reviews, in writing. Say that nobody will be penalised for what happened under the old incentive; otherwise people will hide the changes that need reverting.
- Freeze quality-profile, gate and server-side exclusion changes to a small group (the permissions "Administer Quality Profiles" and "Administer Quality Gates"; remove project-level administration from broad groups).
- Declare a no-blame amnesty to reopen bulk-dismissed issues and remove unjustified exclusions. Triage security findings first (O19).

**Durable design.**

*Configuration as code, reviewed.* Exclusions are allowed only in the repository, never in the server UI, so that they appear in a diff:

```properties
# sonar-project.properties  -- changes require approval from the code-quality owners (see CODEOWNERS)
sonar.projectKey=billing
sonar.sources=src/main/java
sonar.tests=src/test/java
# Each exclusion carries a reason. Generated code only.
sonar.exclusions=**/generated/**,**/*_.java
sonar.coverage.exclusions=**/config/**,**/*Dto.java
```

```
# CODEOWNERS
sonar-project.properties      @org/code-quality-owners
**/pom.xml                    @org/build-owners
```

A CI check fails the build if server-side settings differ from the repository:

```bash
server=$(curl -s -u "$SONAR_TOKEN:" \
  "$SONAR_URL/api/settings/values?component=$KEY&keys=sonar.exclusions" \
  | jq -r '.settings[] | select(.inherited != true) | .key')
[ -z "$server" ] || { echo "Exclusions are set on the server for $KEY; move them to the repository"; exit 1; }
```

*One organisation profile and one gate, changed by pull request.* Keep the profile definition in a repository (export with `api/qualityprofiles/backup`, restore with `api/qualityprofiles/restore`) and apply it from a pipeline. A rule is disabled for everyone, with a recorded reason, or for nobody. The gate applies to new code only (O16): no new blocker issues, coverage on new code, duplication on new code, security hotspots reviewed.

*Overrides exist, but cost something and expire.* A break-glass path is legitimate (a production fix must not wait for a coverage figure), but it is a labelled, logged event:

```groovy
// Jenkinsfile (declarative) -- gate with an audited, time-limited override
stage('Quality gate') {
  steps {
    timeout(time: 10, unit: 'MINUTES') {
      script {
        def qg = waitForQualityGate()          // SonarQube Scanner plugin; needs the server webhook
        if (qg.status != 'OK') {
          if (params.GATE_OVERRIDE_TICKET?.trim()) {
            echo "Quality gate ${qg.status} overridden under ${params.GATE_OVERRIDE_TICKET} by ${currentBuild.getBuildCauses()[0].userId}"
            // record for the weekly report; the ticket carries the approver and the follow-up date
            sh "curl -fsS -X POST \"$OVERRIDE_LOG_URL\" -d \"repo=$JOB_NAME&build=$BUILD_NUMBER&ticket=${params.GATE_OVERRIDE_TICKET}\""
          } else {
            error "Quality gate: ${qg.status}"
          }
        }
      }
    }
  }
}
```

The override needs approval from someone outside the delivering team, creates a follow-up item with a due date, and the count of overrides per month is reported to the director. An override rate above a few per cent means the gate is wrong, and the gate is what gets fixed.

*Change the measures.* The table below is the proposal for the director.

| Audience | Measure | Use |
|---|---|---|
| Team (weekly) | Gate status on new code, new issues by rule, hotspot list (churn x complexity), flaky tests | Diagnostic; the team chooses actions |
| Team + manager (quarterly) | Agreed debt items completed, share of capacity spent, trend of the team's own hotspots | Conversation about investment, not a score |
| Leadership (monthly) | Deployment frequency, lead time for changes, change failure rate, time to restore; escaped defects; on-call pages | Outcomes; trends per team against itself, never a league table |
| Governance (monthly) | Gate overrides, dismissals without comment, profile and exclusion changes | Health of the measuring system |

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep the ranking, add anti-gaming rules | Continuity for the director | An arms race; each closed loophole opens another; data stays untrustworthy | Never; the incentive is the defect |
| Team-owned diagnostics, no targets | Honest data; teams fix what hurts them | Leadership loses a single number; weak teams may do nothing | Default, combined with outcome metrics |
| Outcome metrics (DORA, defects) at leadership level | Measures what the business wants; hard to game with a config file | Lagging; influenced by factors outside the team; can also be gamed (splitting deploys, reclassifying incidents) | Always, as trends per team, in a set of counterbalancing measures |
| Hard gate on new code, no overrides | Simple and strict | Blocks emergency fixes; pressure moves to exclusions | Only where a separate hotfix path exists |
| Gate with audited break-glass | Realistic under release pressure; overrides become data | Needs an approver and a report nobody ignores | Most organisations |
| Capacity allocation for debt (for example 15-20%) | Debt gets paid without heroic business cases | Can become a slush fund without a prioritised list | When teams have a hotspot-based backlog |

### How the fix itself can fail

- **The new measures get gamed too.** Deployment frequency can be inflated by splitting deploys; change failure rate by not declaring incidents. Guardrails: use measures in opposing pairs (speed with stability), define terms centrally (what counts as a failed change), and never attach an individual reward to any of them.
- **Removing the ranking is read as "quality no longer matters".** Replace it the same day with the team-level review and the capacity agreement, and have the director say so.
- **The amnesty reopens thousands of issues and the gate turns red everywhere.** Reopened legacy issues must not affect the new-code gate; they go to the backlog and are triaged by hotspot, not by count.
- **Central control of profiles becomes a bottleneck.** Give the change process a service level (for example, rule-change pull requests answered within three working days) and let any engineer propose changes. A profile nobody can change gets bypassed.
- **Break-glass becomes the normal path.** Report override count per team; require the follow-up to close before the next override is allowed for the same repository.
- **Audit depends on an edition you do not have.** Below Enterprise there is no audit log; rely on configuration in git, the profile changelog API, and a scheduled job that snapshots settings and diffs them.

### Follow-ups

**1.** *What happened, in terms of measurement theory?* Goodhart's law and Campbell's law. The debt figure was a proxy for "how hard is this code to change safely". As a passive observation it correlated loosely with that. Once reward depended on it, people optimised the proxy through the cheapest causal path, which runs through the tool's configuration rather than through the code, so the correlation between proxy and construct collapsed. Two further errors compounded it. The measure has poor construct validity to begin with (a sum of fixed per-rule guesses, blind to change frequency and risk), and the ranking used it for between-team comparison, for which it was never calibrated (different ages, sizes, domains). The general rule: a measure can serve learning or judgement, not both. Used for judgement, the people measured control the inputs and the data degrades.

**2.** *Which measures correlate with delivery and reliability outcomes?* The best-evidenced set is the DORA research (the "Accelerate" work): deployment frequency, lead time for changes, change failure rate and time to restore service, which together predicted organisational performance in that research and move together rather than trading off. From repository mining (Adam Tornhill, "Your Code as a Crime Scene"; Microsoft Research studies on Windows): relative code churn, the number of distinct authors of a file, and change coupling predict defects much better than static complexity alone; complexity matters where it coincides with frequent change. Useful local measures: escaped defects per release, defect density per module, rework rate (changes to lines younger than about three weeks), review turnaround, build time and flake rate (O02, O03), and unplanned work as a share of capacity. Static-analysis counts correlate weakly on their own; they are useful for finding where to look.

**3.** *How should quality data be used with teams?* As a mirror the team holds, not a window management looks through. Each team sees its own trends in its own review, picks one or two things to change, and reports what it chose and what happened. Compare a team only with its own past. Present several measures together so that no single one can be optimised in isolation. Managers ask "what is slowing you down and what do you need", using the data as a prompt. Leadership sees aggregates and outcomes. Individual-level figures (issues per author) are never published; SonarQube can show them and they should stay as a personal aid in the IDE and the pull request.

**4.** *How do you govern rule changes, exclusions and overrides?* Treat the analyser's configuration as production configuration. One organisation-wide profile per language and one gate, stored as code and changed by pull request with a stated reason; extensions for a team are additive (stricter), not subtractive. Exclusions only in the repository, restricted to generated code and enumerated patterns, with code-owner approval and a CI check that the server holds none. Issue dismissal requires a comment, and security dismissals require a second reviewer (O19); sample dismissals monthly. Overrides go through a break-glass parameter that requires a ticket, an approver outside the team and an expiry. Restrict the administration permissions, enable audit logging where the edition provides it, and publish a monthly governance report: profile changes, new exclusions, dismissals without comment, overrides.

**5.** *How do you prioritise real technical debt?* By interest, not principal. Debt in code nobody touches costs nothing until someone touches it. Build a hotspot map: change frequency from version control multiplied by a complexity measure, overlaid with defect and incident history.

```bash
# Change frequency per file over the last year
git log --since=12.months --format= --name-only -- 'src/main' | sort | uniq -c | sort -rn | head -30
# Combine with complexity per file from SonarQube
curl -s -u "$SONAR_TOKEN:" \
  "$SONAR_URL/api/measures/component_tree?component=billing&metricKeys=cognitive_complexity,ncloc&qualifiers=FIL&ps=500" \
  | jq -r '.components[] | [.path, (.measures[] | select(.metric=="cognitive_complexity").value)] | @tsv'
```

Typically a few per cent of files account for most of the change and most of the defects. Rank candidates by (hours lost per month to this code: slow changes, defects, incidents, onboarding) against (cost and risk of fixing), tie them to the roadmap (pay debt in the area you are about to build in), reserve a standing share of capacity, and record the expected benefit so it can be checked afterwards.

### What a weak answer misses

- It blames the engineers for gaming instead of the incentive that made gaming the rational move.
- It proposes a "better" single metric to rank by, repeating the error with a different number.
- It forgets that the SonarQube data is now corrupted and must be repaired (dismissals, exclusions, disabled rules) before it means anything.
- It bans overrides outright instead of making them visible, costly and expiring; or it ignores them.
- It prioritises debt by tool-estimated days rather than by change frequency, defect history and risk.

Related: O16 (gate on new code), O17 (coverage as a target), O19 (dismissal governance), O14 (delivery metrics as evidence), O40 (scorecards without a mandate), O39 (systemic causes rather than individual blame).

---

## O22 — Traces that stop at the queue

### The 60-second answer

A trace is held together by a small context (trace ID, parent span ID, sampling decision, optional baggage) that must be handed over at every boundary: inside a process it lives in a thread-bound "current context", and between processes it is serialised into a carrier (HTTP headers, Kafka record headers). A trace breaks wherever the handover does not happen, and the four symptoms here are four different missing handovers. The Kafka consumer starts a new trace because the headers are not arriving or not being read (propagation disabled, headers dropped by an intermediary such as a connector, mirror or re-publishing step, or the consumer is not instrumented). The custom thread pool and the `@Async` method lose context because the thread that runs the task is not the thread that submitted it and nothing captured the context at submission. The partner's `traceparent` is ignored because the service's extraction styles do not include W3C Trace Context, or a proxy strips the header. I would repair each (configure propagation styles, wrap or register the executor, fix the `@Async` executor, carry headers through every hop), decide deliberately between parent–child and span links for consumer work, and then measure propagation continuously: the share of root spans per service that should not be roots.

### Mechanism from first principles

**What the context is.** A span is a record `(trace_id, span_id, parent_id, name, start, duration, tags)`. The backend assembles a trace by joining spans on `trace_id` and building the tree from `parent_id`. To create a correct child, code needs exactly two values from its caller (trace ID and the caller's span ID) plus the sampling decision, so that all services keep or drop the same trace.

**Between processes: inject and extract.** The client instrumentation serialises the context into the request; the server instrumentation parses it before creating its first span.

```
W3C Trace Context
  traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
               |  |                                |                |
               |  trace-id (128 bit, hex)          parent-id (64)   flags (01 = sampled)
               version
  tracestate:  dd=s:1;o:rum;t.dm:-4,vendorb=...        (vendor-specific key/value list)

Datadog
  x-datadog-trace-id: 1234567890123456789      (lower 64 bits, decimal)
  x-datadog-parent-id: 987654321098765432      (decimal)
  x-datadog-sampling-priority: 1               (-1 user drop, 0 auto drop, 1 auto keep, 2 user keep)
  x-datadog-tags: _dd.p.tid=...                (upper 64 bits of a 128-bit trace ID, other propagated tags)

B3 (Zipkin): X-B3-TraceId, X-B3-SpanId, X-B3-Sampled   or the single header  b3: {trace}-{span}-{sampled}
```

If the receiver is not configured to extract the format the sender injected, it sees no context and starts a root span. Nothing errors; the trace is just cut.

**Inside a process: the current context is bound to a thread.** The tracer keeps a per-thread stack of active scopes. Creating a span reads "current" for its parent. When work moves to another thread, that thread's stack is empty unless something carried the context across:

```
request thread (http-nio-8080-exec-7)            worker thread (pricing-pool-3)
  scope: servlet.request [trace T, span A]         scope: (empty)
    executor.submit(task) --------------------->   task.run()
                                                     jdbc span: parent = none -> NEW trace T'
```

The Java agent fixes this by bytecode-instrumenting `java.util.concurrent`: at `execute`/`submit` it captures a continuation of the active scope and attaches it to the `Runnable`; at `run` it activates it. That covers JDK executors, `ForkJoinPool`, `CompletableFuture`, and frameworks it has integrations for (Reactor, RxJava, Kotlin coroutines, Spring scheduling). It stops where the handoff is not one the agent recognises:

- a hand-rolled queue: one thread puts an object on a `BlockingQueue`, another takes it later (no `Runnable` to attach to);
- an executor class the agent excludes or does not match (dd-trace-java has `dd.trace.executors` to name additional `Executor` classes and `dd.trace.executors.all`, plus `dd.trace.thread-pool-executors.exclude`; verify behaviour for your tracer version);
- work batched across requests (a batching writer that collects items from many traces and flushes them together);
- context captured too late: a task created during one request and executed by a timer after the request's span has finished;
- callbacks from native or unsupported client libraries.

For `@Async`, Spring wraps the call in a `Callable` submitted to a `TaskExecutor`. This normally propagates. It fails when the method is invoked through `this` (no proxy, so the call is not asynchronous at all; see the S-series questions on proxies), when the executor is a custom type outside the instrumented set, or when a `TaskDecorator` replaces the context.

**Through a broker.** The producer instrumentation injects the same headers into Kafka record headers (Kafka 0.11+ has headers). The consumer instrumentation extracts them when the record is polled or processed. Breaks happen when: `DD_KAFKA_CLIENT_PROPAGATION_ENABLED=false` or the topic is in `dd.kafka.client.propagation.disabled.topics`; a component between producer and consumer re-creates records without copying headers (a hand-written bridge, some connectors and stream transformations, a schema-migration job); the consumer hands records to its own worker pool before a consumer span is active; or the consumer is a non-JVM service with a tracer that expects another format.

**Child or link.** Parent–child says "this work is part of that request". A span link says "this work is causally related to that context" without putting it in the same tree. With one message and one consumer invocation shortly after, a child is natural. With a batch (one `poll` returns 500 records from 500 traces), one consumer span cannot have 500 parents; with long delays (a message consumed hours later), a child stretches the trace to hours and distorts duration views.

### Diagnosis

1. **Kafka.** Read the headers on the topic:

```bash
kcat -C -b broker:9092 -t checkout.events -c 3 -f 'key=%k headers=%h\n'
# healthy: headers=x-datadog-trace-id=...,x-datadog-parent-id=...,x-datadog-sampling-priority=1,traceparent=00-...
# broken:  headers=            (or only application headers)
```

   No headers: the producer side is not injecting (integration disabled, propagation disabled, or the record was re-published by something that dropped headers). Headers present: the consumer is not extracting; check that the consumer service runs the agent with the Kafka integration enabled and look at where the consumer span starts.

2. **Tracer start-up configuration.** dd-trace-java logs its effective configuration at start (`DATADOG TRACER CONFIGURATION {...}`). Check `propagation_style_extract`/`inject` (names vary by version) and whether integrations are disabled. Enable `DD_TRACE_DEBUG=true` on one instance briefly to see inject/extract decisions.

3. **Thread hops.** In the trace, read the thread name tag on the orphan root span (`thread.name` is set by the Java tracer). A root span on `pricing-pool-3` for a JDBC call points at the pool. Find how that pool is constructed (custom `ThreadPoolExecutor` subclass, a queue plus hand-started threads, a third-party scheduler).

4. **`@Async`.** Confirm the call goes through the proxy (not `this.method()`), and find which executor `@EnableAsync` uses (`AsyncConfigurer`, a bean named `taskExecutor`, or `SimpleAsyncTaskExecutor`).

5. **Partner headers.** Capture the inbound request at the edge and at the service:

```bash
curl -s https://api.example.com/echo-headers -H 'traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
```

   If the header reaches the service, the extraction style is the problem; if not, the gateway or CDN strips it. Then check that the resulting trace ID in Datadog equals `4bf92f...` (128-bit trace IDs must be enabled end to end to match the partner's ID exactly).

6. **Fleet-wide.** Query for suspicious roots (see follow-up 5): root spans whose operation is a consumer, JDBC or internal-client operation, grouped by service.

### Fix

**Propagation styles (partner interoperability).** Recent Datadog tracers default to `datadog,tracecontext,baggage`; older versions defaulted to `datadog` only, which is the usual reason `traceparent` is ignored. Set it explicitly and identically everywhere so that behaviour does not depend on tracer version:

```bash
# Extract and inject both formats; extraction tries styles in the listed order.
DD_TRACE_PROPAGATION_STYLE=datadog,tracecontext,baggage
# At a trust boundary you may prefer different behaviour for inbound public traffic:
#   continue (default) | restart (new trace, incoming context kept as a span link) | ignore
DD_TRACE_PROPAGATION_BEHAVIOR_EXTRACT=continue
DD_TRACE_128_BIT_TRACEID_GENERATION_ENABLED=true     # default true in current tracers
```

If the partner uses B3, add `b3multi` (or the single-header style) to the list. Make sure the API gateway forwards `traceparent`, `tracestate` and `baggage`.

**Kafka.** Keep propagation enabled, and fix every hop that rebuilds records:

```java
// A bridge that re-publishes must copy headers, or the trace is cut here.
ProducerRecord<String, byte[]> out =
    new ProducerRecord<>(targetTopic, null, in.timestamp(), in.key(), in.value(), in.headers());
producer.send(out);
```

For a consumer that fans records out to its own worker pool, submit the work while the per-record consumer span is active (so the instrumented executor captures it), or carry the context explicitly as below.

**Custom thread pool.** Cheapest first: make it an ordinary `ThreadPoolExecutor`/`ExecutorService` so the agent instruments it, or name its class in `dd.trace.executors` (verify for your version). Where the handoff is a hand-rolled queue, carry the context with the task. Using the OpenTelemetry API, which dd-trace-java supports when `dd.trace.otel.enabled=true` (tracer 1.24.0+; depend on `opentelemetry-api` only, not the SDK):

```java
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;

final class Job {
    final Context context = Context.current();   // captured on the submitting thread
    final Runnable work;
    Job(Runnable work) { this.work = work; }
}

// submitting thread
queue.put(new Job(() -> priceService.reprice(orderId)));

// worker thread
Job job = queue.take();
try (Scope ignored = job.context.makeCurrent()) {  // spans created here are children of the submitter's span
    job.work.run();
}

// For executors: wrap once instead of touching call sites
ExecutorService traced = Context.taskWrapping(rawExecutor);
```

**`@Async`.** Use a standard executor bean, and call through the proxy:

```java
@Configuration
@EnableAsync
class AsyncConfig implements AsyncConfigurer {
    @Override
    public Executor getAsyncExecutor() {
        ThreadPoolTaskExecutor ex = new ThreadPoolTaskExecutor();   // wraps a JDK ThreadPoolExecutor: instrumented
        ex.setCorePoolSize(8);
        ex.setMaxPoolSize(8);
        ex.setQueueCapacity(200);
        ex.setThreadNamePrefix("async-");
        ex.initialize();
        return ex;
    }
}
```

**Batch consumption: span links.** One span for the batch, linked to each producing context:

```java
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

static final TextMapGetter<Headers> GETTER = new TextMapGetter<>() {
    public Iterable<String> keys(Headers h) {
        List<String> keys = new ArrayList<>();
        h.forEach(x -> keys.add(x.key()));
        return keys;
    }
    public String get(Headers h, String key) {
        Header x = h.lastHeader(key);
        return x == null ? null : new String(x.value(), StandardCharsets.UTF_8);
    }
};

void handleBatch(ConsumerRecords<String, byte[]> records) {
    Tracer tracer = GlobalOpenTelemetry.getTracer("settlement-consumer");
    SpanBuilder sb = tracer.spanBuilder("settlement.batch").setSpanKind(SpanKind.CONSUMER);
    for (ConsumerRecord<String, byte[]> r : records) {
        Context remote = GlobalOpenTelemetry.getPropagators().getTextMapPropagator()
                .extract(Context.root(), r.headers(), GETTER);
        SpanContext sc = Span.fromContext(remote).getSpanContext();
        if (sc.isValid()) sb.addLink(sc);
    }
    Span span = sb.startSpan();
    try (Scope s = span.makeCurrent()) {
        process(records);
    } finally {
        span.end();
    }
}
```

Span-link support through the OpenTelemetry API depends on the tracer version; verify for yours. For queue latency itself, Datadog Data Streams Monitoring (`DD_DATA_STREAMS_ENABLED=true`) measures end-to-end pipeline latency and lag across topics without relying on a single trace tree.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Consumer span as child of producer span | One trace shows request and asynchronous work together | Trace duration includes queue time; huge traces with fan-out; consumer inherits the producer's sampling decision | One message, one handler, processed within seconds |
| New trace with span link | Clean separate traces; works for batch, fan-in and long delays; consumer can sample independently | One more click to navigate; some views do not follow links | Batch consumption, delayed or scheduled processing, replays |
| Rely on agent auto-instrumentation | No code; uniform | Silent gaps at hand-rolled handoffs; depends on agent version | Default for standard executors and clients |
| Manual context capture (`Context.current()` / `makeCurrent()`) | Works for any handoff | Code to maintain; leaks if a scope is not closed | Custom queues, batching components |
| Extract several formats | Interoperates with partners and mixed fleets | Conflicting contexts possible; trust question on public edges | During migrations and with partners |
| Restart traces at the public edge, keep a link | No outsider controls your trace IDs or sampling | Partner cannot see a single trace across companies | Untrusted callers |

### How the fix itself can fail

- **Scope leaks.** A `Scope` that is not closed leaves a context active on a pooled thread; the next unrelated task becomes a child of the wrong trace. Always use try-with-resources; watch for traces with implausible duration or thousands of spans.
- **Giant traces.** Making every consumer a child of a fan-out producer yields traces with tens of thousands of spans that are truncated or unreadable. Use links for fan-out.
- **Trusting inbound sampling decisions.** A partner sending `sampled=1` on every request forces 100% ingestion for that traffic. Apply your own sampling rules at the edge or use `restart`.
- **Header growth and old consumers.** Trace headers add bytes to each record; consumers that deserialise headers strictly, or Kafka clients older than 0.11 in a mixed environment, can fail. Roll out per topic (`dd.kafka.client.propagation.disabled.topics` as an escape hatch).
- **Mixed 64-bit and 128-bit IDs.** A service that truncates to 64 bits breaks correlation with the partner's ID and with logs. Upgrade tracers before relying on W3C IDs.
- **Baggage leakage.** Baggage is forwarded to every downstream call, including third parties. Do not put personal data in it; strip at egress.

### Follow-ups

**1.** *What is in a trace context, and how does it cross process boundaries?* Trace ID (128-bit in W3C; Datadog historically 64-bit, now 128-bit by default with the upper bits in `x-datadog-tags`), the parent span ID, the sampling decision, vendor state (`tracestate`, where Datadog stores origin and sampling mechanism under the `dd=` key), and baggage (arbitrary key/values, in the separate W3C `baggage` header). It crosses a boundary by injection into a carrier and extraction on the other side: HTTP and gRPC headers, Kafka/JMS/AMQP message headers, SQS message attributes, or, where no header mechanism exists, a field in the payload envelope. The receiver creates its first span with `trace_id` = extracted trace ID and `parent_id` = extracted span ID, and honours the sampling decision so the trace is complete or absent, not partial.

**2.** *How does context cross thread boundaries inside a JVM, and where does automatic instrumentation stop?* The active context is thread-bound state. The agent rewrites `Executor` implementations, `ForkJoinTask`, `CompletableFuture` and similar classes so that a continuation of the active scope is captured when a task is submitted and re-activated around `run`. Reactive libraries need their own integrations because one logical flow hops across many threads without a submit per hop. It stops at handoffs that are not task submissions (objects on a queue, ring buffers, batching collectors), at executor classes that are excluded or unrecognised, at tasks scheduled to outlive the request, and at context captured at the wrong time (for example a `CompletableFuture` created at start-up and completed by a request). There, capture and activate explicitly. Virtual threads are a further case to verify per tracer version.

**3.** *How is context carried through a message broker, and should consumer work be a child or a link?* In message headers, injected by the producer instrumentation and extracted by the consumer instrumentation; every intermediate component that re-creates the message must copy them. Child when the message is the continuation of a request (one-to-one, processed soon, same sampling decision desired). Link when a consumer span covers several messages, when processing is delayed or replayed, when one message fans out to many consumers and the tree would explode, or when the consumer should make its own sampling decision. OpenTelemetry's messaging conventions lean towards links for batch receive for the same reason. Either way, record queue time explicitly (the difference between the record timestamp and processing start) because it is otherwise the invisible gap in the trace.

**4.** *How do you interoperate with other propagation formats?* Configure extraction for every format callers send and injection for every format callees understand: `DD_TRACE_PROPAGATION_STYLE=datadog,tracecontext,baggage` plus `b3multi` if needed, or separate `..._EXTRACT` and `..._INJECT` lists. When several headers are present, the tracer continues the first valid context in the configured order and records other valid, different contexts as span links, and it preserves `tracestate` entries from other vendors when re-injecting. Standardise the fleet on W3C Trace Context as the common format, enable 128-bit IDs, and make gateways and meshes forward (not regenerate) the headers. At untrusted edges decide whether to continue, restart or ignore.

**5.** *How do you detect broken propagation systematically?* Measure it. A root span should be an entry point: an edge HTTP request, a scheduled job, a consumer of a topic whose producers are untraced. Anything else as a root is an orphan. Keep a per-service metric of "root spans whose operation is not an expected entry operation" divided by all root spans, from a span-based metric or a scheduled trace query, and alert on change after deploys. Complement with: a synthetic transaction that sends a known `traceparent` and asserts through the API that one trace contains spans from every expected service; a contract test in CI that runs produce-then-consume with the agent attached and asserts the consumer span's trace ID; the service map (a producer with no edge to its known consumer); and Data Streams Monitoring pathways for queues. Review the orphan rate on the service scorecard (O40).

### What a weak answer misses

- It treats all four breaks as one problem ("propagate headers") and misses that two are in-process thread handoffs.
- It makes every consumer a child and never mentions span links, batch consumption, or the effect on trace duration and size.
- It does not know the tracer's default propagation styles depend on version, or that intermediaries drop headers.
- It ignores trust: inbound contexts from partners can force sampling and inject baggage.
- It has no way to detect the next break other than someone noticing during an incident.

Related: O23 (sampling decisions travel with the context), O25 (executor queue time is invisible without spans), O26 (trace IDs in logs), O27 (OpenTelemetry API for custom instrumentation), J39 (profiling), and the S-series questions on `@Async` proxies.

---

## O23 — The failing request was not sampled

### The 60-second answer

A uniform 1% decision taken at the start of a request cannot know that the request will fail, so it keeps 1% of failures, and for a 1-in-5,000 failure that is one trace per 500,000 requests. The answer is not "sample more"; it is "stop sampling uniformly". I would separate three things that are often conflated. Trace metrics (request count, error count, latency distribution) are computed from all spans before sampling, so rates and percentiles do not depend on the sample rate. Ingestion is what is sent to Datadog and billed by volume; it should be biased towards what is interesting: all errors (the Agent's error sampler, checked to be actually effective with our tracer configuration), rare resources, a low base rate for the high-volume healthy path, and a higher rate for the endpoint under investigation. Retention (indexing) is a separate, later filter over ingested spans that decides what is searchable for 15 or 30 days. For this incident I would, today, raise sampling to 100% for that one resource with a per-second cap, make sure the failure is marked as an error on the span (a failure returned as HTTP 200 is invisible to every error sampler), and add an on-demand force-keep keyed on a customer attribute. If we need "keep every slow trace" decided after the fact, that requires tail-based sampling in an OpenTelemetry Collector tier, which I would only build if the cheaper mechanisms prove insufficient.

### Mechanism from first principles

**The arithmetic of uniform head sampling.** Let the failure probability be p = 1/5,000 and the sample rate s = 1%.

```
P(a given request is a traced failure) = p x s = 1/500,000
Endpoint at 50,000 requests/day  ->  10 failures/day  ->  0.1 traced failures/day
P(no traced failure in a week)   =  (1 - 0.01)^70  =  0.49
Endpoint at 2,000,000 requests/day -> 400 failures/day -> 4 traced/day (found, but 99% of evidence discarded)
```

So at modest volume "no trace exists" is the expected outcome, not bad luck. And the stated 1% may not be the effective rate: by default the Datadog Agent computes per-service rates to hit a target of about 10 traces per second per Agent (`DD_APM_TARGET_TPS`, called `DD_APM_MAX_TPS` in older versions) and sends those rates back to tracers; a tracer-side `DD_TRACE_SAMPLE_RATE` overrides that and is then capped by `DD_TRACE_RATE_LIMIT` (default 100 traces per second per service instance).

**Head-based sampling.** The root service decides when the trace starts and propagates the decision (`x-datadog-sampling-priority`, the `sampled` flag in `traceparent`). Every downstream service honours it, so traces are complete. It is cheap: unsampled traces cost almost nothing. Its limit is information: at decision time only the request's attributes are known (service, resource, headers), not its outcome.

**Tail-based sampling.** Every span is produced and exported; a component buffers all spans of a trace until the trace is judged complete (a wait time after the first span), then applies policies with full knowledge: any error, duration over a threshold, a specific attribute. It needs memory proportional to (spans per second x wait time), and all spans of one trace must reach the same decision-maker, which in a horizontally scaled Collector tier means a first layer that routes by trace ID.

**Datadog's pipeline, in order.**

```
application + tracer                     Datadog Agent (trace-agent)                    Datadog backend
--------------------                     ---------------------------                    ---------------
all spans created
   |-- trace metrics (hits, errors, latency sketches) computed on 100% ---------------> metrics (not sampled)
   |
   |-- head decision: sampling rules / sample rate / agent-provided rates
   |        keep -> send                  forward kept traces  ----------------------->  INGESTED spans
   |        drop -> (may still be sent    error sampler: keep traces with error spans    (billed by volume;
   |                 to the Agent,        that head sampling dropped, up to                Live Search for
   |                 see below)           DD_APM_ERROR_TPS (default 10/s per Agent)        15 minutes)
   |                                      rare sampler (off by default since 7.41):            |
   |                                      up to 5 traces/s of unseen                           v
   |                                      env/service/name/resource/status combinations   retention filters
   |-- single-span rules: keep individual spans even when the trace is dropped           -> INDEXED spans
   |-- manual keep (USER_KEEP priority)                                                   (searchable 15 days;
                                                                                           intelligent filter 30 days)
```

Two details decide whether errors are actually kept:

1. **The span must be an error.** The error sampler looks for spans with the error flag. A failure returned as HTTP 200 with an error body, a business rejection, a client-side timeout where the server completed normally, or an exception caught and swallowed leaves no error on any span. Server spans are marked as errors for 5xx by default; 4xx are not.
2. **The Agent must see the trace.** When tracer-side sampling is configured and the tracer computes trace statistics itself, the tracer can drop unsampled traces before they reach the Agent, and then the Agent's error and rare samplers have nothing to work on. The Agent feature flag `DD_APM_FEATURES=error_rare_sample_tracer_drop` exists for this interaction; the exact behaviour depends on Agent and tracer versions, so verify with the `ingestion_reason:error` volume rather than assuming.

**Retention is a second filter.** Ingested spans are all visible in Live Search for 15 minutes. After that only indexed spans remain: the Intelligent Retention Filter (diversity sampling that keeps at least one trace per environment, service, operation and resource combination each 15 minutes, with errors and high latency represented, plus a 1% flat sample; retained 30 days), the default error filter, and custom retention filters (a span query plus a rate, retained 15 days). A trace can be ingested and still be unfindable next week.

### Diagnosis

1. **Establish the effective rates.** In APM > Ingestion Control, read per service: ingested bytes, the configured mechanism (Agent `auto` or tracer `rule`) and the effective rate. Or query the usage metric by reason:

```
sum:datadog.estimated_usage.apm.ingested_bytes{service:orders-api} by {ingestion_reason}.as_count().rollup(sum, 3600)
# reasons include: auto, rule, error, rare, manual, single_span, otel, rum, synthetics
```

   If `error` is zero for a service that has errors, the error sampler is not effective for it.

2. **Check that the failure is an error in telemetry.** Use the unsampled trace metrics:

```
sum:trace.servlet.request.errors{service:orders-api,resource_name:post_/orders/_id/confirm}.as_count()
sum:trace.servlet.request.hits{service:orders-api,resource_name:post_/orders/_id/confirm} by {http.status_code}.as_count()
```

   If hits show 1 in 5,000 responses with status 500 and errors show the same count, the failure is visible and only sampling is missing. If errors is zero, the failure is not marked: find what the customer actually receives (status code, body, or a timeout at the load balancer) from access logs.

3. **Check tracer configuration** in the tracer's start-up log line (`DATADOG TRACER CONFIGURATION`): `DD_TRACE_SAMPLE_RATE`, `DD_TRACE_SAMPLING_RULES`, `DD_TRACE_RATE_LIMIT`, and Agent settings `DD_APM_ERROR_TPS`, `DD_APM_ENABLE_RARE_SAMPLER`, `DD_APM_FEATURES`.

4. **Check retention.** In APM > Retention Filters, see which filters exist and their rates. Search Live Search (last 15 minutes, all ingested) for `service:orders-api status:error`; if failures appear there but not in the indexed search an hour later, the gap is retention.

5. **Use logs meanwhile.** Logs are not sampled by the tracer. With trace IDs injected (O26), `service:orders-api status:error @http.url_details.path:"/orders/*/confirm"` gives the failing requests' attributes now, even without traces.

### Fix

**Immediate: full sampling for the affected resource, capped.**

```bash
# Tracer (dd-trace-java). Rules are evaluated in order; first match wins.
DD_TRACE_SAMPLING_RULES='[
  {"service":"orders-api","resource":"POST /orders/?/confirm","sample_rate":1.0,"max_per_second":50},
  {"service":"orders-api","name":"servlet.request","resource":"GET /health","sample_rate":0.0},
  {"service":"orders-api","sample_rate":0.01}
]'
DD_TRACE_RATE_LIMIT=100          # overall cap per service instance (default 100)
```

Where Remote Configuration is enabled, the same per-resource rate can be set from the Ingestion Control page without a redeploy; prefer that for an investigation and remove it afterwards. Resource names must match what the tracer reports (check the exact string in APM; path parameters are normalised).

**Make failures errors, and force-keep them.** For failures that do not throw, mark the span and force the keep in code:

```java
import datadog.trace.api.DDTags;
import io.opentracing.Span;
import io.opentracing.tag.Tags;
import io.opentracing.util.GlobalTracer;

ConfirmResult result = confirmService.confirm(orderId);
if (!result.accepted()) {
    Span span = GlobalTracer.get().activeSpan();
    if (span != null) {
        span.setTag(Tags.ERROR, true);                       // visible to error metrics and the error sampler
        span.setTag("confirm.reject_reason", result.reason());
        span.setTag(DDTags.MANUAL_KEEP, true);               // USER_KEEP priority: ingest the whole trace
    }
}
```

A manual keep set late still keeps the local trace, but upstream services that already dropped their part will be missing; that is the inherent limit of deciding after the head.

**Agent: keep errors and rare paths.**

```yaml
# Datadog Agent (Helm values excerpt / environment)
env:
  - name: DD_APM_ERROR_TPS            # error sampler budget per Agent, default 10
    value: "20"
  - name: DD_APM_ENABLE_RARE_SAMPLER  # off by default since Agent 7.41; up to 5 traces/s per Agent
    value: "true"
  - name: DD_APM_FEATURES             # let error/rare samplers consider traces dropped by tracer rules; verify for your versions
    value: "error_rare_sample_tracer_drop"
```

**Single-span ingestion** keeps specific spans (for example every call to the payment provider) even when the trace is dropped, which preserves evidence about a dependency at low cost:

```bash
DD_SPAN_SAMPLING_RULES='[{"service":"orders-api","name":"http.request","sample_rate":1.0,"max_per_second":50}]'
```

**Retention filters** (APM > Retention Filters, or the API): keep `service:orders-api status:error` at 100% as trace-level; keep `@duration:>2s env:prod` at 100%; keep `resource_name:"POST /orders/?/confirm"` at 100% for the investigation only; leave the Intelligent Retention Filter on.

**If outcome-based keeping is required: tail sampling in a Collector tier.** Two layers, because all spans of a trace must reach one instance:

```yaml
# Layer 1 (agents or a small gateway): route by trace ID
exporters:
  loadbalancing:
    routing_key: traceID
    protocol:
      otlp:
        tls: { insecure: true }
    resolver:
      k8s:
        service: otel-sampling.observability
service:
  pipelines:
    traces: { receivers: [otlp], exporters: [loadbalancing] }
---
# Layer 2 (stateful sampling collectors)
processors:
  tail_sampling:
    decision_wait: 30s            # default 30s; must exceed the longest trace you want judged whole
    num_traces: 200000            # traces held in memory (default 50000)
    expected_new_traces_per_sec: 2000
    policies:
      - name: errors
        type: status_code
        status_code: { status_codes: [ERROR] }
      - name: slow
        type: latency
        latency: { threshold_ms: 2000 }
      - name: investigated-customer
        type: string_attribute
        string_attribute: { key: customer.id, values: ["C-48213"] }
      - name: baseline
        type: probabilistic
        probabilistic: { sampling_percentage: 1 }
exporters:
  datadog:
    api: { key: ${env:DD_API_KEY} }
service:
  pipelines:
    traces: { receivers: [otlp], processors: [tail_sampling], exporters: [datadog] }
```

With tail sampling, trace metrics must still be computed on unsampled data, before the sampler (the Datadog connector in the Collector, or tracer/Agent-side stats); otherwise request rates are scaled by an unknown factor.

**Budget.** Give each team an ingestion budget and alert on `datadog.estimated_usage.apm.ingested_bytes` by service. Datadog's Adaptive Sampling (Agent 7.53+, Java tracer 1.34+, Remote Configuration) adjusts per-resource rates towards a monthly volume target for onboarded services; it does not cover volume from locally configured rules.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Uniform head sampling at 1% | Cheap, complete traces, simple | Rare events almost never captured | Baseline for high-volume healthy traffic only |
| Per-resource head rules | Full detail where needed, decided at the root | Must know in advance which resource; rules live in configuration | Investigations, low-volume critical endpoints |
| Agent error and rare samplers | Errors kept regardless of head rate, no code | Per-Agent budgets; needs error-flagged spans; may give partial traces; version-dependent interaction with tracer rules | Always on |
| Manual keep in code | Precise, business-aware | Decision is late, upstream parts may be missing; code change | Business failures that are not exceptions |
| Tail sampling in Collectors | Decide on outcome (error, latency); complete traces | Stateful tier, memory, routing by trace ID, added delay, another thing to operate | Large fleets where latency-based keeping matters and cost of 100% ingestion is prohibitive |
| 100% ingestion, selective retention | Everything in Live Search for 15 minutes; simple | Ingestion bill scales with traffic | Low-volume or highest-criticality services |

### How the fix itself can fail

- **A 100% rule on a hot resource multiplies the bill.** Always pair `sample_rate: 1.0` with `max_per_second`, and put an expiry on investigation rules.
- **Error storms exhaust the error budget.** During an outage with thousands of errors per second, `DD_APM_ERROR_TPS` caps what is kept, which is what you want for cost, but means "all errors" is not literal. Trace metrics still count them all.
- **Partial traces.** Error-sampler and manual-keep traces can lack upstream or downstream services that already dropped. Know this when reading them.
- **Tail sampler loses traces silently.** `num_traces` too small evicts traces before a decision; `decision_wait` shorter than the trace splits it; a scaling event in the sampling tier re-routes a share of trace IDs mid-trace. Monitor the processor's own metrics (dropped, evicted, late spans) and scale the tier conservatively.
- **Statistics computed after sampling.** Any dashboard built from indexed span counts understates rates by the sampling factor. Use trace metrics or span-based metrics generated from ingested spans.
- **The rule never matches.** Resource names are normalised; test the rule and confirm via `ingestion_reason:rule` volume for that resource.

### Follow-ups

**1.** *What are head-based and tail-based sampling, and what does each require?* Head-based: the decision is made at the root span from what is known at request start and propagated in the trace context so every service agrees. It requires consistent propagation (O22) and nothing else; cost is proportional to the kept fraction. It cannot select on outcome. Tail-based: the decision is made after the trace is complete. It requires exporting every span from every service (full tracer overhead and network cost inside your estate), a buffer holding all spans for the decision wait, routing so that one instance sees the whole trace (a load-balancing layer keyed by trace ID), capacity planning for memory, and separate computation of unsampled metrics. Hybrid designs are common: head sampling to bound volume, with error and rare samplers, single-span rules and manual keep to rescue the interesting part.

**2.** *How do Datadog's ingestion controls and retention filters relate?* They are two stages with separate billing meters. Ingestion controls (Agent default rates, tracer `DD_TRACE_SAMPLE_RATE` and `DD_TRACE_SAMPLING_RULES`, rate limits, error and rare samplers, single-span rules, manual keep, Adaptive Sampling) determine which spans leave your infrastructure; ingested spans are billed by volume and are all searchable in Live Search for 15 minutes. Retention filters then select which ingested spans are indexed and kept (15 days for custom filters, 30 for the Intelligent Retention Filter, at the time of writing); indexed spans are billed by count. A span must pass both to be findable next week. Retention cannot recover what ingestion dropped, so the design order is: ingest what you might need, index what you will search.

**3.** *Are metrics derived from traces affected by sampling?* The standard APM trace metrics (`trace.<operation>.hits`, `.errors`, and the latency distribution) are computed from 100% of spans by the tracer or the Agent before sampling, so request rate, error rate and latency percentiles are accurate at any sample rate. That is why monitors and SLOs should use them. What is affected: custom span-based metrics (generated from ingested spans, so they reflect ingestion sampling), anything counted from indexed spans in Trace Explorer analytics, and, in setups where spans arrive already sampled (tail sampling upstream without a stats stage, or direct OTLP intake), the backend-computed statistics. State which of these a dashboard uses.

**4.** *How do you guarantee traces for errors and rare paths?* Make them identifiable and give them their own budget. Errors: ensure failures set the error flag on a span (including business failures and non-exception paths), keep the Agent error sampler on and verify it by `ingestion_reason:error`, add a 100% retention filter for `status:error` on critical services. Rare paths: enable the rare sampler or add explicit sampling rules for low-volume resources (a rate of 1.0 on an endpoint with ten requests an hour costs nothing), and rely on diversity sampling in retention. For "guarantee" in the strict sense, only 100% ingestion or tail sampling with adequate buffers delivers it; state the residual gaps (budgets under storms, partial traces).

**5.** *How do you capture a specific customer's requests on demand?* Three mechanisms, in order of preference. First, a force-keep in the edge service driven by a runtime flag: an interceptor that checks whether the customer or tenant ID is in a short, expiring allow-list from the feature-flag service and sets manual keep on the root span, so the decision is made at the head and propagates to all downstream services. Second, a debug header (for example `X-Debug-Trace: <signed token>`) that support staff or the customer can send and that triggers the same keep; it must be authenticated, or anyone can inflate the bill. Third, tag-based sampling rules (`DD_TRACE_SAMPLING_RULES` supports matching on `tags`) where the attribute is set on the root span early. Add a matching retention filter (`@customer.id:C-48213`) and a time limit on all of it.

```java
@Component
class DebugSamplingInterceptor implements HandlerInterceptor {
    private final FlagClient flags;                           // returns a small, expiring set
    DebugSamplingInterceptor(FlagClient flags) { this.flags = flags; }

    @Override
    public boolean preHandle(HttpServletRequest req, HttpServletResponse res, Object handler) {
        String customerId = (String) req.getAttribute("customerId");   // set by authentication
        Span span = GlobalTracer.get().activeSpan();
        if (span != null && customerId != null) {
            span.setTag("customer.id", customerId);                    // spans can carry high-cardinality IDs
            if (flags.tracedCustomers().contains(customerId)) {
                span.setTag(DDTags.MANUAL_KEEP, true);
            }
        }
        return true;
    }
}
```

### What a weak answer misses

- It conflates ingestion with retention, or does not know trace metrics are unsampled.
- It says "keep all errors" without checking that the failure is an error on a span, or that the error sampler sees traces the tracer dropped.
- It reaches for tail-based sampling without counting its operational cost, or for 100% sampling without a cap.
- It has no on-demand mechanism and no expiry or budget for investigation rules.
- It ignores that late keep decisions produce partial traces.

Related: O22 (the decision travels in the context), O24 (span volume and cost), O26 (logs with trace IDs as the fallback), O27 (Collector tier), O35 (alerts use unsampled metrics).

---

## O24 — The observability bill tripled

### The 60-second answer

Each of the four causes is a signal stored in a more expensive place than the question it answers requires. A metric tagged with `user_id` and `request_id` is not a metric; it is an event log stored at time-series prices, and 40 million series is the direct product of tag cardinalities. Debug logs and full access logs are being ingested and indexed when almost nobody searches them. Span ingestion doubled because an upgrade changed what is instrumented or how it is sampled. I would work in three passes. Stop the bleeding within days: drop the two tags at the source (or restrict the metric's queryable tags as a stopgap), turn debug off, add index exclusion filters for access and health-check logs, and cap span ingestion with sampling rules. Then map each signal to the cheapest store that answers its question: aggregates in metrics with bounded tags, per-request detail in sampled spans and logs, bulk logs in an archive with rehydration, counts as log-based metrics. Then make it not recur: cost shown per team through usage attribution, monitors on the estimated-usage metrics, client-side limits on tag values, index quotas, and a review step for new telemetry. Throughout, protect what incident response needs: error logs, trace metrics, SLO metrics and security or audit logs are not candidates for cuts.

### Mechanism from first principles

**How a metric becomes 40 million series.** A time series is one unique combination of metric name and tag values (the host tag included). The number of series for a metric is bounded by the product of the cardinalities of its tags and in practice equals the number of distinct combinations observed:

```
checkout.request.duration  tagged  endpoint (30) x status (6) x host (200)      <=  36,000 series
add user_id (2,000,000 active users)                                            ->  bounded only by traffic
add request_id (unique per request)                                             ->  one series per request
```

With `request_id` every data point is its own series: 40 million requests in the hour is 40 million series. The store allocates index entries and retention for a series that will receive exactly one point. If the metric is a distribution, each combination counts as five custom metrics (count, sum, min, max, avg), and enabling percentiles adds another five per combination. Datadog bills custom metrics on the average number of distinct series per hour over the month (at the time of writing), above a per-host allotment, so a series that exists for one hour costs 1/720 of a month, but a tag that mints new series every hour pays every hour.

**Logs: three meters.** Ingestion is billed by bytes. Indexing is billed by event count and by retention period. Archives are your own object storage. Every log line passes through ingestion (and can feed pipelines, log-based metrics, Live Tail and archives) and only then is offered to indexes. Exclusion filters on an index drop a percentage of matching logs from that index; the logs are still ingested, still archived and still counted by log-based metrics. Debug logging multiplies volume by ten to a hundred. Access logs at one line per request are, at 2,000 requests per second, 173 million events per day, of which the useful aggregate (rate, status, latency by endpoint) is already a metric.

**Spans.** APM is billed by host plus ingested span volume (bytes) plus indexed spans beyond the included amounts. An upgrade can double ingestion in several ways: new integrations enabled by default produce more spans per trace (a span per template render, per Redis command, per internal filter); a tracer default changed sampling behaviour; a configuration key was renamed and the sampling rule silently stopped applying; or a new service-to-service hop made more services roots.

```
signal            cheapest store that answers it                    wrong store (what happened)
----------------  ------------------------------------------------  --------------------------------
"rate by endpoint"      metric, tags endpoint/status                 access logs indexed
"which user failed"     span tag / log attribute (sampled, indexed)  metric tag user_id
"all lines for req X"   logs with trace_id, short retention          metric tag request_id
"what happened 5 months ago" archive + rehydration                   90-day index
```

### Diagnosis

1. **Where did the money go.** Plan & Usage > Usage and Cost Summary for the quarter by product; then the estimated-usage metrics for the trend and the day it changed:

```
sum:datadog.estimated_usage.metrics.custom{*}                      # indexed custom metrics
sum:datadog.estimated_usage.metrics.custom.by_metric{*} by {metric_name}   # top offenders
sum:datadog.estimated_usage.logs.ingested_bytes{*} by {service}.as_count().rollup(sum, 86400)
sum:datadog.estimated_usage.logs.ingested_events{datadog_is_excluded:false} by {datadog_index,service}.as_count()
sum:datadog.estimated_usage.apm.ingested_bytes{*} by {service,ingestion_reason}.as_count().rollup(sum, 86400)
```

   These are estimates (Datadog states a typical 10–20% difference from billed usage); they are for detection and attribution, not reconciliation. Tag availability on each metric varies; verify the names in your account.

2. **Metrics.** Metrics > Volume Management (or Summary) sorted by cardinality lists the top metrics and, per metric, the cardinality of each tag key. The offending metric shows `user_id` and `request_id` with millions of values. Also check which tags are actually queried: Datadog shows tags not used in any dashboard, monitor or API query in the last 30 days.

3. **Logs.** Log Explorer patterns view, grouped by `service` and `status`, over a day: the top ten patterns usually account for most volume. `status:debug` by service finds the three services. Check each index's filter, exclusion filters and retention.

4. **Spans.** Compare before and after the upgrade: spans per trace by service (`trace.*.hits` by operation name gives span counts per operation), `ingestion_reason` split, and the tracer start-up configuration log to see which integrations are enabled and which sampling rules were parsed. Read the framework's and tracer's release notes for the upgrade.

5. **Who uses what.** Before deleting anything, list dashboards and monitors that reference the metric or log query (the API search endpoints for monitors and dashboards). Unqueried telemetry is safe to cut; queried telemetry needs a replacement first.

### Fix

**Stop the bleeding.**

*Metric tags, at the source.* The durable fix is in the code that emits the tags:

```java
// Before: one time series per request
Timer.builder("checkout.request.duration")
     .tag("endpoint", endpoint).tag("user_id", userId).tag("request_id", requestId)
     .register(registry).record(duration);

// After: bounded tags on the metric; identifiers on the span and the log
Timer.builder("checkout.request.duration")
     .tag("endpoint", endpoint)                 // route template, not raw path
     .tag("status_class", statusClass)          // 2xx / 4xx / 5xx
     .tag("customer_tier", tier)                // 3 values
     .register(registry).record(duration);

Span span = GlobalTracer.get().activeSpan();
if (span != null) { span.setTag("usr.id", userId); }
MDC.put("usr.id", userId);                      // request id / trace id are already in the MDC
```

A guard in the shared metrics configuration so that no single mistake can do this again:

```java
@Bean
MeterRegistryCustomizer<MeterRegistry> cardinalityGuards() {
    return registry -> registry.config()
        // refuse forbidden tag keys everywhere
        .meterFilter(MeterFilter.ignoreTags("user_id", "request_id", "session_id", "email", "trace_id"))
        // cap distinct values of 'endpoint' on HTTP server metrics; beyond the cap, deny new series
        .meterFilter(MeterFilter.maximumAllowableTags(
            "http.server.requests", "uri", 200, MeterFilter.deny()));
}
```

*Stopgap without a deploy.* Metrics without Limits lets you set an allow-list of queryable tags per metric; only those combinations are indexed, and the full volume is billed as ingested custom metrics at a lower rate (at the time of writing). Configure the metric to `endpoint, status_class, env, service`. Check the estimate first: Datadog warns not to save a configuration where indexed exceeds ingested. In Terraform:

```hcl
resource "datadog_metric_tag_configuration" "checkout_duration" {
  metric_name         = "checkout.request.duration"
  metric_type         = "distribution"
  tags                = ["env", "service", "endpoint", "status_class"]
  include_percentiles = true
}
```

*Logs.* Turn debug off (and make the level changeable at runtime with an expiry; Spring Boot's `/actuator/loggers` endpoint, guarded). Then index selectively:

```hcl
resource "datadog_logs_index" "main" {
  name           = "main"
  retention_days = 15
  daily_limit    = 200000000                  # hard stop for the index; alert well before it
  filter {
    query = "*"
  }

  exclusion_filter {
    name       = "health-checks"
    is_enabled = true
    filter {
      query       = "@http.url_details.path:(\"/health\" OR \"/ready\")"
      sample_rate = 1.0
    }
  }
  exclusion_filter {
    name       = "access-logs-2xx-keep-5pct"
    is_enabled = true
    filter {
      query       = "source:nginx @http.status_code:[200 TO 399]"
      sample_rate = 0.95
    }
  }
  exclusion_filter {
    name       = "debug"
    is_enabled = true
    filter {
      query       = "status:debug"
      sample_rate = 1.0
    }
  }
}
```

`sample_rate` in an exclusion filter is the fraction excluded. Exclusion can be applied per trace ID so that the lines kept for a request are kept together and line up with sampled traces. Before excluding access logs, generate the metrics they were used for (a log-based metric counting requests by `service`, `status_class`, with a distribution of duration), and send everything to an archive (S3, GCS or Azure Storage) for rehydration on demand. For logs that must stay queryable for months but are rarely queried, Flex Logs is the cheaper tier at the time of writing. To cut ingestion itself (not only indexing), drop at the Agent with `log_processing_rules` of type `exclude_at_match`, or stop emitting; that also removes the line from archives, so reserve it for true noise.

*Spans.* Find which operations multiplied, disable integrations that add no diagnostic value (`DD_INTEGRATION_<NAME>_ENABLED=false` in dd-trace-java), restore sampling rules, and set explicit per-service rates and caps (O23). Trace metrics stay accurate.

**Durable: ownership and guardrails.** See follow-ups 4 and 5; the mechanisms are usage attribution by `team` tag, monitors on estimated usage with per-team thresholds, quotas, the client-side guard above, and a lightweight telemetry review.

```json
{
  "name": "Custom metrics growth: {{metric_name.name}}",
  "type": "query alert",
  "query": "change(avg(last_1d),last_1w):sum:datadog.estimated_usage.metrics.custom.by_metric{*} by {metric_name} > 50000",
  "message": "A metric gained more than 50k series in a week. Check tag cardinality in Metrics Volume Management. @slack-observability-cost",
  "options": { "notify_no_data": false, "thresholds": { "critical": 50000, "warning": 20000 } }
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Remove high-cardinality tags in code | Permanent; also reduces client and Agent load | Needs deploys; loses per-user metric queries (move to spans/logs) | Always, as the real fix |
| Metrics without Limits allow-list | Immediate, no deploy, reversible | Still pays ingested rate; excluded tags not queryable; can cost more if misconfigured | Stopgap, and for third-party or shared metrics |
| Index exclusion filters with sampling | Large indexing saving; logs still archived and countable | Excluded lines not searchable without rehydration; ingestion still billed | Access logs, health checks, chatty info logs |
| Drop at source / Agent | Cuts ingestion cost too | Gone for good; no archive | Debug output, known noise |
| Archive + rehydration | Cheap long retention | Minutes to hours to query; rehydration is billed | Compliance, rare investigations |
| Flex Logs | Queryable long retention at lower cost | Slower queries; not for monitors or real-time use | High-volume logs queried occasionally |
| Lower span sampling | Linear saving on ingestion | Fewer example traces; rare paths need rules (O23) | High-volume healthy endpoints |
| Leave the vendor / self-host | Possibly lower unit price | Engineering time, migration, new failure modes | Only with a full cost model; not as a reaction to one invoice |

### How the fix itself can fail

- **Cutting what incident response needs.** An exclusion filter that matches error logs, or removing a tag a page-level monitor groups by, creates the next undetected outage (O30). Guardrail: list monitors and dashboards using each signal before the change; after the change check for monitors in No Data.
- **Log-based metrics inherit cardinality.** A log-based metric grouped by `user_id` recreates the original problem at custom-metric prices.
- **The allow-list raises the bill.** When most tag combinations are needed, indexed plus ingested can exceed the original. Use the estimator.
- **Quotas drop the wrong logs.** A daily index quota stops indexing for the rest of the day, including errors, if a noisy service exhausts it at noon. Put critical logs (errors, audit) in their own index with its own quota, and alert at 70–80% of quota.
- **Sampled access logs break forensics.** Security and billing disputes may require every request. Keep full access logs in the archive with integrity controls; confirm retention with security and legal.
- **Cost pressure produces under-instrumentation.** If teams are charged without context they delete useful telemetry. Publish a baseline that is "free" (standard RED metrics, error logs, default traces) and charge for what exceeds it.

### Follow-ups

**1.** *How are custom metrics billed, and what is cardinality?* A custom metric, in Datadog's billing sense, is one unique combination of metric name and tag values including host. Count, rate and gauge types count one per combination; the Agent-side histogram type produces five per combination by default (max, median, avg, 95th percentile, count); a distribution produces five (count, sum, min, max, avg) and five more when percentile aggregations are enabled. The billable figure is the average over the month of the number of distinct custom metrics per hour, beyond an allotment per host that depends on the plan, at the time of writing. Cardinality is the number of distinct values of a tag, and a metric's series count is the number of distinct observed combinations, which grows multiplicatively with each tag. The engineering rule: before adding a tag, multiply.

**2.** *Where do high-cardinality dimensions belong?* In events, not in aggregates: span tags and log attributes. Those stores are built for per-request records, are indexed for search by arbitrary attribute, are sampled or retention-limited, and their cost scales with the number of events kept, not with the number of distinct values. A metric answers "how many, how fast, how full" over a bounded set of groups. For "top users by error count" use log or span analytics over the retained window, or a purpose-built aggregate (a top-N computed in a stream job, or a bucketed tag such as customer tier or a hash bucket). Exemplars are the bridge where supported: a metric data point carrying one example trace ID.

**3.** *How do you separate log ingestion, indexing and archiving?* Treat them as three decisions per log category. Ingest: does the line leave the host at all? Drop true noise at the source or the Agent; everything else is ingested so that it can be archived, counted and tailed. Index: is it worth paying to search it interactively for N days? Route to indexes by filter (first matching index wins), give indexes different retention (errors 15–30 days, info 3–7 days, audit as required), and use exclusion filters with sampling for high-volume low-value categories. Archive: everything ingested goes to object storage in your account, tagged, with lifecycle rules, and is rehydrated by query and time range when needed. Counting needs (rates, error ratios) are served by log-based metrics computed at ingestion, before exclusion.

**4.** *How do you attribute cost to teams?* Require `team` (and `service`, `env`) tags on everything: Unified Service Tagging plus a `team` label injected from the service catalogue at deploy time, enforced by an admission policy. Configure Usage Attribution on those tag keys so Datadog reports each product's usage per team, and the `by_tag` estimated-usage metrics for near-real-time views. Publish a monthly showback per team with trend and top three drivers, and unit cost (observability cost per million requests) so that growth with traffic is distinguished from waste. Allocate untagged usage to the platform team at first, which creates the right incentive to fix tagging. Whether to move from showback to chargeback is an organisational choice; visibility alone usually removes the worst half.

**5.** *What guardrails prevent the next explosion?* Layered, from cheapest to latest. In the shared library: a deny-list of tag keys, caps on distinct tag values per metric, route templates instead of raw paths, default log level with time-limited runtime overrides. In CI: a lint over metric and log statements (forbidden tag names, logging inside loops at info level) and a diff of new metric names in pull requests for review by the observability owners. In the pipeline: Agent-side filtering of known noise, sampling rules as code. In the vendor: Metrics without Limits on the largest metrics, index quotas with warning thresholds, ingestion caps for spans. In monitoring: monitors on estimated-usage metrics, in total and per team, on rate of change and against a budget; the growth alert above caught at day one what the invoice shows at day ninety. In process: a quarterly review of unqueried metrics and unused indexes, and a named owner for the bill.

### What a weak answer misses

- It treats cost reduction as deletion, without mapping each question to the store that answers it cheaply.
- It does not do the cardinality multiplication, or misses that distributions and percentiles multiply the count again.
- It does not know that excluded logs are still ingested (and billed for ingestion), still archived and still usable for metrics.
- It cuts without checking which monitors and dashboards depend on the signal.
- It fixes this invoice and adds no attribution, usage alerts or client-side limits.

Related: O23 (span sampling), O26 (identifiers in logs and spans), O28 (distribution metrics), O31 (choosing tags), O40 (cost tied to owners), O30 (do not create blind monitors).

---

## O25 — Two seconds missing from the trace

### The 60-second answer

A span measures wall-clock time between two instrumented points; child spans exist only where a library is instrumented. A 2.3 s server span with 180 ms of children means 2.12 s were spent in code or in waits that have no span, and at peak, on 1% of requests, a wait is far more likely than computation. The candidates, roughly in order of prior probability for a Java service: waiting to borrow a database connection from the pool, waiting in an executor queue (or for a `Future` result), blocked on a lock, stopped by a garbage-collection or other safepoint pause, runnable but not running because the container hit its CPU quota, connection set-up (DNS, TCP, TLS) outside the client span, serialisation of a large payload, and writing the response to a slow client. I would not guess. I would line the slow traces up against saturation metrics for the same host and second (pool pending and acquire time, executor queue depth, GC pauses, CPU throttling), open the profiler's per-span timeline for a few slow traces to see what the request's thread was doing, and then make the winning wait a first-class measurement: a span and a timer for connection acquisition and for queue wait. The fix follows from the cause, and I confirm it on the p99 and p99.9 of the endpoint and on the wait metric itself, at peak, over comparable periods.

### Mechanism from first principles

**What the gap is.** The tracer records, for each span, a start timestamp and a duration. The server span starts when the instrumented entry point (servlet filter chain or framework handler) is entered and ends when it returns. Children are created by instrumented clients: JDBC statement execution, the HTTP client call. Everything else is "self time" of the parent.

```
servlet.request  |=====================================================================| 2300 ms
                 |....wait A....|[SQL 40]|...wait B...|[HTTP 120]|[SQL 20]|....C....|
children                         40                    120        20                  = 180 ms
unexplained      A + B + C = 2120 ms
```

Where the gap sits relative to the children is the first clue. Before the first SQL span: waiting for a connection (the JDBC span normally covers statement execution, not `DataSource.getConnection()`), or authentication filters, or deserialising the request. Between spans: lock waits, executor handoffs, computation, GC. After the last child: serialising and writing the response, post-commit hooks. Spread evenly or random: GC, throttling.

**Each candidate at the mechanism level.**

- *Connection-pool acquisition.* HikariCP defaults to 10 connections (`maximumPoolSize`) and waits up to 30 s (`connectionTimeout`). If each request holds a connection for h seconds, one instance sustains at most `pool / h` requests per second. If the transaction is open across the 120 ms HTTP call (a `@Transactional` method calling a remote service, or open-session-in-view), h is about 180 ms and capacity is 10 / 0.18 = 55 requests per second per instance. At a peak of 50 per second utilisation is 0.9; queueing theory says waits grow as 1/(1 - utilisation), and short bursts above 55 create queues that take seconds to drain. That produces exactly "1% of requests, at peak, about two seconds" (S08, S17).
- *Executor queue wait.* A request submits work to a bounded pool and blocks on `Future.get()` or `join()`. If all workers are busy the task sits in the queue; the queue time belongs to nobody's span. The worker's spans, once it runs, are short.
- *Lock contention.* A `synchronized` block or `ReentrantLock` around a shared resource (a cache loader, a non-thread-safe client, a rate limiter, synchronous logging to a slow appender). The thread state is BLOCKED or WAITING; no CPU is used.
- *GC and safepoint pauses.* A stop-the-world pause halts every application thread; all in-flight requests gain the pause length. A 2 s pause is unusual for G1 at moderate heap sizes but occurs with a full GC, humongous allocation pressure, or time-to-safepoint stalls (J17). The signature: every request in flight on that JVM at that instant is slow by the same amount.
- *CPU throttling.* The Linux Completely Fair Scheduler quota gives a container `limit x 100 ms` of CPU time per 100 ms period. A JVM with many threads (request threads, GC threads, JIT) can use the whole quota in the first 20 ms and then be descheduled for the remaining 80 ms of each period. Threads are runnable but not running; from inside the JVM time just passes. Repeated over consecutive periods this adds hundreds of milliseconds to seconds.
- *Connection set-up.* DNS resolution, TCP connect and TLS handshake for a new outbound connection may sit outside the HTTP client span, depending on the client and instrumentation; at peak the client pool grows and more requests pay this.
- *Serialisation and response writing.* Building a multi-megabyte JSON response is CPU time in the server span. Writing it to a client with a slow link blocks the request thread when the socket buffer is full, and whether that is inside the span depends on when the framework flushes.
- *Not in the span at all.* Time queued before the server span starts (the accept queue, waiting for a container request thread) makes the client or load-balancer span longer than the server span. That is a different symptom: compare the caller's span with the server span to see it (N-series questions on queues at the edge).

### Diagnosis

Work from cheap correlation to direct observation.

1. **Characterise the slow traces.** In Trace Explorer, `service:orders-api resource_name:"POST /orders" @duration:>2s`, grouped by `host` / pod, then by time. Concentrated on a few pods: local saturation (pool, throttling, a noisy neighbour). All pods at the same instant: a shared dependency or lock in a shared resource. Bursts where every in-flight request on a pod is slow: a pause.

2. **Where in the span is the gap?** Open ten slow traces and note the position of the gap (before first SQL, between, after). Ten traces with the gap immediately before a SQL span is strong evidence for connection acquisition.

3. **Saturation metrics for the same pods and minutes.**

| Hypothesis | Metric (Micrometer / Datadog) | Confirming picture |
|---|---|---|
| Pool wait | `hikaricp.connections.pending` (gauge), `hikaricp.connections.acquire` (timer), `hikaricp.connections.usage`, `hikaricp.connections.active` vs `.max`, `hikaricp.connections.timeout` | pending > 0 and active = max at peak; acquire max about 2 s; usage (hold time) about 180 ms |
| Executor queue | `executor.queued`, `executor.active`, `executor.pool.size` (Micrometer `ExecutorServiceMetrics`) | queued > 0 while active = pool size |
| Request threads | `tomcat.threads.busy` vs `tomcat.threads.config.max` (needs `server.tomcat.mbeanregistry.enabled=true`) | busy = max |
| GC | `jvm.gc.pause` (Micrometer timer, max), Datadog runtime metrics `jvm.gc.major_collection_time`, `jvm.gc.minor_collection_time` | a pause of about 2 s at the trace's timestamp |
| CPU throttling | `kubernetes.cpu.cfs.throttled.seconds`, `kubernetes.cpu.cfs.throttled.periods` / `kubernetes.cpu.cfs.periods`; `container.cpu.throttled` (verify the name in your account) | throttled share of periods rising at peak while CPU usage sits at the limit |

4. **Logs and the kernel for pauses and throttling.**

```bash
# GC and safepoints (JDK 11+): pauses and time-to-safepoint
java -Xlog:gc*,safepoint:file=/var/log/app/gc.log:time,uptime,level,tags:filecount=5,filesize=50m ...
grep -E "Pause (Young|Full|Remark)|Safepoint" gc.log | awk '$NF+0 > 500'      # anything over 500 ms

# cgroup v2 throttling counters inside the container
cat /sys/fs/cgroup/cpu.stat
# nr_periods 412345   nr_throttled 80211   throttled_usec 5123456789    <- nr_throttled growing fast at peak
```

5. **See the thread directly.** With the Datadog Continuous Profiler enabled, a slow trace's Code Hotspots tab breaks the span's time into CPU, lock, I/O and other wall time by method, and the span timeline view shows one lane per thread with what it was doing, with runtime activity such as GC in lanes above. Without it: take thread dumps at peak (`jcmd <pid> Thread.print` three times, five seconds apart) and count request threads by top frame:

```
"http-nio-8080-exec-41" ... WAITING (parking)
    at jdk.internal.misc.Unsafe.park
    at java.util.concurrent.SynchronousQueue$TransferStack.transfer ...
    at com.zaxxer.hikari.util.ConcurrentBag.borrow(ConcurrentBag.java)
    at com.zaxxer.hikari.pool.HikariPool.getConnection(HikariPool.java)
```

   Forty threads parked in `ConcurrentBag.borrow` is the pool. Threads BLOCKED on `<0x...> (a com.example.RateTable)` is a lock. Or use async-profiler in wall-clock mode (`asprof -e wall -t -d 60 -f wall.html <pid>`) or Java Flight Recorder events `jdk.JavaMonitorEnter`, `jdk.ThreadPark`, `jdk.GarbageCollection` (J39).

6. **Decide.** One hypothesis should now explain the timing, the hosts and the 1% rate. If two remain, instrument (below) and let production answer.

### Fix

**Immediate mitigation** depends on the finding; for the most common one (pool wait): scale out instances to lower per-instance utilisation, and lower `connectionTimeout` so that requests fail fast instead of waiting two seconds (pair with a clear error and a retry policy). Do not simply raise `maximumPoolSize` across 40 instances without checking the database's connection limit (D-series).

**Make the wait visible permanently.** Spring Boot registers HikariCP's Micrometer metrics automatically. Add the acquisition as a span. dd-trace-java has an integration for `DataSource.getConnection()` that is disabled by default (`-Ddd.integration.jdbc-datasource.enabled=true`, producing a `database.connection` span; verify the name for your tracer version). A version-independent alternative is a thin wrapper:

```java
public final class TracedDataSource extends DelegatingDataSource {     // org.springframework.jdbc.datasource
    private final Tracer tracer = GlobalOpenTelemetry.getTracer("pool");

    public TracedDataSource(DataSource target) { super(target); }

    @Override
    public Connection getConnection() throws SQLException {
        Span span = tracer.spanBuilder("db.pool.acquire").startSpan();
        try (Scope ignored = span.makeCurrent()) {
            return super.getConnection();
        } catch (SQLException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
```

Executor queue wait, as a metric and a span attribute:

```java
final class QueueTimed implements Runnable {
    private final Runnable delegate;
    private final long enqueuedNanos = System.nanoTime();
    private final Timer queueTimer;

    QueueTimed(Runnable delegate, Timer queueTimer) { this.delegate = delegate; this.queueTimer = queueTimer; }

    @Override public void run() {
        long waited = System.nanoTime() - enqueuedNanos;
        queueTimer.record(waited, TimeUnit.NANOSECONDS);
        Span.current().setAttribute("executor.queue_wait_ms", TimeUnit.NANOSECONDS.toMillis(waited));
        delegate.run();
    }
}

Timer queueTimer = Timer.builder("executor.queue.wait").tag("pool", "pricing")
        .publishPercentileHistogram().register(registry);
pricingExecutor.execute(new QueueTimed(task, queueTimer));
```

**Durable fix by cause.**

| Cause | Durable fix |
|---|---|
| Pool wait from long holds | Shorten the hold: do the remote call outside the transaction, disable open-session-in-view (`spring.jpa.open-in-view=false`), keep transactions to the SQL only. Then size the pool from measured hold time and the database's limit. |
| Executor queue | Size the pool for the blocking profile, bound the queue, apply a timeout on the caller, separate pools per dependency (bulkheads), shed load when the queue is full. |
| Lock | Reduce the critical section, replace with a concurrent structure or per-key locking, make the logging appender asynchronous with a bounded queue. |
| GC / safepoint | Fix allocation spikes or heap sizing; investigate time-to-safepoint (J17). |
| CPU throttling | Raise or remove the CPU limit while keeping the request, set `-XX:ActiveProcessorCount` to match, reduce thread counts; scale out. |
| Response to slow clients | Buffer at the proxy so the application thread is released; stream with limits; compress. |

```yaml
# application.yml -- pool settings sized deliberately, with fast failure
spring:
  jpa:
    open-in-view: false
  datasource:
    hikari:
      maximum-pool-size: 20          # from: peak rps per instance x hold time x headroom, within the DB limit
      connection-timeout: 500        # ms; fail fast rather than queue for seconds (minimum allowed is 250)
      leak-detection-threshold: 2000 # ms; logs a stack trace for connections held longer than this
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Correlate with runtime metrics first | Fast, no change needed | Indirect; one-minute granularity can hide a two-second event | Always the first step |
| Continuous profiler linked to spans | Direct view of what the thread did, in production, always on | Licence cost; small overhead; lock and wall-time detail depends on profiler engine and JDK | Services where latency matters; makes this question a five-minute task |
| Thread dumps / async-profiler on demand | No standing cost; precise | Needs access at the right moment; manual | When no continuous profiler exists |
| Add spans for pool and queue waits | The wait appears in every trace from now on | More spans (cost); small overhead | For any shared, bounded resource |
| Bigger pool | Removes the wait quickly | Moves the queue into the database; more connections, memory and contention there | Only with evidence the database has headroom |
| Shorter hold time | Raises capacity without more connections | Code changes; transaction boundaries move | The usual right answer |
| Fail fast (short acquisition timeout) | Bounds latency; makes saturation visible as errors | Errors instead of slow successes; needs retry discipline | When callers have deadlines anyway |

### How the fix itself can fail

- **Pool increase overloads the database.** 40 instances x 20 connections = 800 connections; PostgreSQL at `max_connections = 500` refuses them, or accepts them and slows under contention. Check the product, use a server-side pooler if needed.
- **Fail-fast timeouts plus retries amplify load.** A 500 ms acquisition timeout with three client retries triples demand during saturation. Use retry budgets and backoff (N-series).
- **The wrapper span changes the picture.** The `db.pool.acquire` span also covers creating a new physical connection (TCP, TLS, authentication) when the pool grows; read it together with `hikaricp.connections.creation`.
- **Removing the CPU limit affects neighbours.** Without limits a runaway service can starve others on the node; keep requests accurate and watch node-level saturation.
- **Fixing one wait exposes the next.** With the pool no longer the bottleneck, more concurrent queries reach the database and lock waits or the downstream HTTP dependency become the constraint. Expect to iterate; that is why the waits are instrumented permanently.
- **Profiler overhead or safepoint bias.** Verify overhead on one instance first; prefer profilers that sample without safepoint bias (J39).

### Follow-ups

**1.** *Which waits are typically not instrumented?* Acquiring a resource rather than using it: a database connection from the pool, an HTTP connection from the client pool, a permit from a semaphore, bulkhead or rate limiter. Queueing: executor queues, time before a request thread picks the request up, time a message spent in a broker. Synchronisation: monitors, locks, `Future.get()`, `CountDownLatch`. Runtime and operating system: GC and other safepoint operations, class loading and JIT deoptimisation on cold paths, CPU throttling, run-queue delay on an overcommitted node, page faults and swap. Network set-up: DNS, TCP connect, TLS handshake. Plain computation without a client call: JSON serialisation, object mapping, template rendering, encryption, logging to a synchronous appender. Framework work around the handler: filters, interceptors, transaction commit, response flush.

**2.** *How do you distinguish waiting for a connection, a lock, a thread or the CPU?* By thread state plus the resource's own gauge. Connection: the request thread is parked in the pool's borrow method; pool `pending` > 0 with `active = max`; the gap sits immediately before a SQL span. Lock: thread BLOCKED on a monitor or parked in `AbstractQueuedSynchronizer`, with one owner thread visible in the dump; JFR `jdk.JavaMonitorEnter` events with long durations; CPU is low. Thread (executor): the request thread is parked in `FutureTask.get` or `CompletableFuture.join`, while the pool's `queued` > 0 and `active = size`; the worker's spans start late relative to submission. CPU: threads are RUNNABLE in ordinary code, yet wall time far exceeds CPU time; `nr_throttled` climbs, or node run-queue length is high; all requests on the pod slow down together, with no single resource saturated. GC: every thread stops for the same interval and the GC log has a matching pause.

**3.** *How does a profiler linked to traces help?* It answers "what was this request's thread doing during the gap" without new instrumentation. The profiler samples stacks continuously and tags samples with the active span and trace IDs; the backend can then show, for one span or aggregated for an endpoint, time by method split into CPU, lock wait, I/O and other wall-clock categories. In Datadog this is Code Hotspots on the span, Endpoint Profiling for the aggregate, and a timeline view showing each thread's activity during the span with GC and other runtime activity alongside; for Java it is on by default when profiling is enabled on Linux, at the time of writing (verify the wall-clock and timeline requirements for your JDK and tracer). For a wait, the value is the wall-clock view: a CPU-only profile shows nothing for a parked thread, which is itself a finding ("2 s elapsed, 15 ms of CPU").

**4.** *What custom instrumentation would you add?* A timer and a span for acquisition of every bounded shared resource: database pool (already exposed by HikariCP; add the span), HTTP client pool lease time, semaphores and bulkheads. Queue wait for every executor that requests wait on, as a timer and as an attribute on the task's span. For Kafka consumers, record time in queue (now minus record timestamp). Spans around known heavy in-process steps (serialisation of large responses, report rendering) only where profiling shows they matter, to avoid span inflation. Gauges for the saturation of each resource (active/max, queue depth) and dashboards that put them next to latency percentiles. Keep tags low-cardinality (pool name, not query text).

**5.** *How do you confirm the fix?* State the prediction first: "if the cause is pool wait, then after shortening the hold time, `hikaricp.connections.acquire` p99 falls from about 2 s to under 5 ms at the same peak load, `pending` stays at 0, and the endpoint's p99 falls from about 2.3 s to about 250 ms". Then compare like with like: same weekday peak, same traffic level, distribution metrics aggregated across all hosts (O28), looking at p99 and p99.9 and at the share of requests over 1 s, not the mean. Canary the change against a concurrent baseline (O09). Check the trace view: the gap is gone or is now a visible, short `db.pool.acquire` span. Check for displacement: database connections, database CPU, downstream latency. Keep a monitor on the wait metric so a regression pages before customers notice.

### What a weak answer misses

- It names one suspect (usually GC) instead of enumerating candidates and discriminating between them with evidence.
- It does not use the position of the gap within the span or the per-host pattern as clues.
- It raises the pool size without computing hold time or checking the database's limits.
- It forgets CPU throttling, where the JVM sees nothing wrong.
- It fixes the instance and does not leave permanent instrumentation of the wait.

Related: J17 (safepoint stalls), J39 (profiling), S08 and S17 (connection-pool holds), O22 (context across executors), O28 (correct percentiles for verification), O31 (saturation signals), O09 (canary comparison).

---

## O26 — Three tools and two hours to connect one request

### The 60-second answer

The engineers are doing by hand a join that the telemetry should carry in its own fields. Correlation needs two kinds of shared keys. Resource identity, the same on every signal from a given process: `service`, `env`, `version`, plus host, pod and container tags (Datadog calls the first three Unified Service Tagging). Request identity, on every event that belongs to one request: `trace_id` and `span_id`, written into each log line by the logging framework's mapped diagnostic context (MDC), so that a trace opens its logs and a log opens its trace. Logs must be structured (JSON) so those keys are fields, not text to be parsed. Version must be an immutable build identifier set at deploy time, with deployment events marked on the timeline, so "what changed" is answered by the tool. With those in place the path during an incident is: monitor, to the service's dashboard filtered by the same tags, to slow traces, to the exact log lines and the host and pod metrics of the instance that served them, to the version that introduced it. Across 300 services this is delivered as a default, not a document: a shared starter and base image that configure it, deployment templates that set the labels, admission policy and CI checks that reject what is missing, and a scorecard.

### Mechanism from first principles

**Why the join fails today.** Each signal is produced by a different component with its own notion of identity:

```
metrics   host agent / StatsD     service name = "orders" (from a dashboard tag someone typed)
traces    tracer                  service name = "orders-api" (from DD_SERVICE or the jar name)
logs      log shipper             service name = "order_service" (from the container image name), body = free text
```

To go from a trace to its logs, the engineer needs a key present in both. With no shared field the only common attribute is time, and at 2,000 requests per second a one-second window contains 2,000 candidates across 40 pods. That is the "search by timestamp and guess".

**Resource identity.** A fixed set of tags, attached by the platform rather than typed by people, identical in spelling and value on every signal. In Datadog: `env`, `service`, `version` (reserved tags that the product uses to link views), and infrastructure tags the Agent adds (`host`, `kube_namespace`, `pod_name`, `container_id`). In Kubernetes the source of truth is three labels on the workload and the pod template; the Agent reads them for container metrics and logs, and they are passed to the tracer as environment variables. In OpenTelemetry the same idea is the resource: `service.name`, `deployment.environment.name`, `service.version`.

**Request identity.** The tracer holds the active span in thread-bound context (O22). The logging framework has a thread-bound map, the MDC, whose entries are attached to every log event from that thread. Log injection means: when a span is activated, the tracer puts `dd.trace_id` and `dd.span_id` into the MDC; when the scope closes, it removes them. A structured encoder writes MDC entries as JSON fields:

```
{"@timestamp":"2026-11-30T10:15:02.412Z","level":"ERROR","logger_name":"c.e.orders.ConfirmService",
 "message":"confirm rejected","thread_name":"http-nio-8080-exec-7",
 "dd.trace_id":"6841e2f500000000a3ce929d0e0e4736","dd.span_id":"67270660291832501",
 "dd.service":"orders-api","dd.env":"prod","dd.version":"2026.11.30-4f2a91c",
 "order_id":"90211","reject_reason":"STOCK_CHANGED"}
```

The backend indexes `dd.trace_id` as the log's trace ID, so the trace view lists exactly the lines emitted within that trace, and each line links back to the span. Because the context is thread-bound, a log line emitted on a thread where context was lost has no IDs: broken propagation shows up as uncorrelated logs.

**Why unstructured text defeats this.** A text line must be parsed by a pattern (grok) that breaks when someone changes the message; multi-line stack traces split into separate events; numbers are strings; there is no reliable place for IDs. A structured event is a set of typed fields, so filtering (`@order_id:90211`), aggregation (count by `reject_reason`) and joins (by `trace_id`) need no parsing.

**Version.** If `version` is absent or is `latest`, the question "did this start with a deploy" has no answer in the telemetry. With an immutable version tag on every signal, the backend can split any metric by version and compare error rate and latency between the new and the previous version (Datadog Deployment Tracking does this from the `version` tag on traces).

### Diagnosis

Gather evidence of the current state so the work can be prioritised.

1. **Naming drift.** Export distinct `service` values from each signal and compare:

```bash
# Metrics, traces and logs each have a list of services; diff them
curl -s -H "DD-API-KEY: $DD_API_KEY" -H "DD-APPLICATION-KEY: $DD_APP_KEY" \
  "https://api.datadoghq.com/api/v2/services/definitions?page[size]=100" | jq -r '.data[].attributes.schema."dd-service"' | sort > catalog.txt
# Log side: Log Explorer, group by service, export. Trace side: APM service list. Then:
comm -3 logs.txt traces.txt
```

   Expect variants (`orders`, `orders-api`, `order_service`) and logs with `service` equal to an image name.

2. **Coverage of each key**, as percentages per team:
   - logs with a trace ID: `env:prod -@dd.trace_id:*` versus all, grouped by service (logs from request paths without a trace ID);
   - spans and logs without `version`: `env:prod -version:*`;
   - workloads without the labels: `kubectl get deploy -A -o json | jq -r '.items[] | select(.spec.template.metadata.labels["tags.datadoghq.com/service"] == null) | "\(.metadata.namespace)/\(.metadata.name)"'`;
   - share of log volume that is JSON (by `source` or by a parsed-attribute count).

3. **Walk one incident path** with a stopwatch on a representative service: from a monitor to a trace to its logs to the pod's metrics to the deploy. Note each manual step. This is the baseline for "two hours" and the demonstration for sponsors.

4. **Check tracer configuration** on a sample: is the agent attached, is `DD_LOGS_INJECTION` effective, is the logging pattern or encoder actually writing the MDC fields.

### Fix

**Recommended design.**

*1. One identity, set once, at deploy.* The deployment template (Helm chart or Kustomize base owned by the platform team) sets the labels; everything else derives from them:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders-api
  labels:
    tags.datadoghq.com/env: "prod"
    tags.datadoghq.com/service: "orders-api"
    tags.datadoghq.com/version: "2026.11.30-4f2a91c"      # build id: date + git short SHA, set by the pipeline
spec:
  template:
    metadata:
      labels:
        tags.datadoghq.com/env: "prod"
        tags.datadoghq.com/service: "orders-api"
        tags.datadoghq.com/version: "2026.11.30-4f2a91c"
        team: "orders"
    spec:
      containers:
        - name: app
          image: registry.example.com/orders-api:2026.11.30-4f2a91c
          env:
            - name: DD_ENV
              valueFrom: { fieldRef: { fieldPath: "metadata.labels['tags.datadoghq.com/env']" } }
            - name: DD_SERVICE
              valueFrom: { fieldRef: { fieldPath: "metadata.labels['tags.datadoghq.com/service']" } }
            - name: DD_VERSION
              valueFrom: { fieldRef: { fieldPath: "metadata.labels['tags.datadoghq.com/version']" } }
            - name: DD_LOGS_INJECTION
              value: "true"
            - name: JAVA_TOOL_OPTIONS
              value: "-javaagent:/opt/datadog/dd-java-agent.jar"
```

With the Datadog Cluster Agent's admission controller enabled, the three `DD_*` variables are injected from the labels automatically. The service name is the name in the service catalogue; one name, used for the repository, the deployment, the dashboards and the on-call rotation.

*2. Structured logs with trace identifiers.* Logback with logstash-logback-encoder:

```xml
<!-- logback-spring.xml, shipped in the shared starter -->
<configuration>
  <appender name="JSON" class="ch.qos.logback.core.ConsoleAppender">
    <encoder class="net.logstash.logback.encoder.LogstashEncoder">
      <!-- MDC entries (dd.trace_id, dd.span_id, dd.service, dd.env, dd.version, and your own) are included by default -->
      <throwableConverter class="net.logstash.logback.stacktrace.ShortenedThrowableConverter">
        <maxDepthPerThrowable>30</maxDepthPerThrowable>
        <rootCauseFirst>true</rootCauseFirst>
      </throwableConverter>
    </encoder>
  </appender>
  <appender name="ASYNC" class="ch.qos.logback.classic.AsyncAppender">
    <queueSize>8192</queueSize>
    <discardingThreshold>0</discardingThreshold>   <!-- do not silently drop INFO and below; see failure modes -->
    <neverBlock>true</neverBlock>
    <appender-ref ref="JSON"/>
  </appender>
  <root level="INFO"><appender-ref ref="ASYNC"/></root>
</configuration>
```

dd-trace-java injects the correlation identifiers into the MDC automatically for JSON logs since tracer 0.74.0; setting `DD_LOGS_INJECTION=true` explicitly removes doubt across versions. If logs must stay as text for a while, put the IDs in the pattern (`%X{dd.trace_id} %X{dd.span_id}`) and parse them in a log pipeline with a trace ID remapper. With 128-bit trace IDs, check that the logged ID is the full 128-bit form so it matches W3C IDs from partners (a tracer setting; verify for your version).

Log with fields, not string concatenation:

```java
import static net.logstash.logback.argument.StructuredArguments.kv;

log.warn("confirm rejected {} {}", kv("order_id", orderId), kv("reject_reason", reason));
// message: "confirm rejected order_id=90211 reject_reason=STOCK_CHANGED", plus JSON fields order_id and reject_reason
```

For code without an active span (a scheduler thread), the tracer API exposes `CorrelationIdentifier.getTraceId()` and `getSpanId()` (they return `"0"` when no span is active).

*3. Metrics carry the same tags.* The Agent adds the labels to container and integration metrics. For application metrics sent with Micrometer/DogStatsD, set common tags from the same variables so that a custom metric can be filtered exactly like a trace:

```java
@Bean
MeterRegistryCustomizer<MeterRegistry> commonTags(Environment env) {
    return r -> r.config().commonTags(
        "service", env.getRequiredProperty("DD_SERVICE"),
        "env",     env.getRequiredProperty("DD_ENV"),
        "version", env.getRequiredProperty("DD_VERSION"));
}
```

(With origin detection the Agent can add these itself; do one or the other consistently. Note that `version` as a metric tag multiplies series during rollouts only briefly, which is acceptable; O24.)

*4. Deployments on the timeline.* The pipeline posts an event at each deploy, tagged identically, so dashboards can overlay it, and Deployment Tracking compares versions:

```bash
curl -fsS -X POST "https://api.datadoghq.com/api/v1/events" \
  -H "DD-API-KEY: $DD_API_KEY" -H "Content-Type: application/json" -d @- <<JSON
{ "title": "Deployed orders-api 2026.11.30-4f2a91c to prod",
  "text": "commit 4f2a91c, pipeline $BUILD_URL",
  "tags": ["service:orders-api","env:prod","version:2026.11.30-4f2a91c","event_type:deployment"] }
JSON
```

*5. Rollout.* Start with the ten services involved in most incidents, measure the incident path again, then roll through the estate via the starter and the chart. Follow-up 5 covers enforcement.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Unified tags from workload labels | One source of truth; works for all signals and languages | Requires templates and policy; migration of dashboards that used old names | Always |
| Rename services to the canonical name | Clean joins | Breaks existing monitors and dashboards keyed on old names; history splits | Do it once, with a mapping period and automated monitor updates |
| JSON logs | Reliable fields, no parsing, trace linkage | Less readable on a console; slightly larger lines | All services; give developers a local pretty-printer profile |
| Keep text logs and parse in pipelines | No application change | Fragile patterns, parsing cost, multi-line problems | Third-party software you cannot change |
| Trace ID in every log line | Exact request-level join | A few dozen bytes per line; none on threads without context | Always |
| Correlate by a business ID only (order ID) | Works across asynchronous flows and days | Not automatic; only where the ID exists | In addition, as log fields and span tags |
| `version` on metrics | Split any metric by version | Extra series during rollouts | Standard request and error metrics; avoid on very high-cardinality metrics |

### How the fix itself can fail

- **Trace IDs present but not linked.** The field is logged under a different name, or as a decimal 64-bit value while traces use 128-bit hex; the backend does not connect them. Test the link in the UI as an acceptance step, not just the presence of the field.
- **Sampling mismatch.** Logs are kept for a request whose trace was not sampled, or the reverse; the link leads nowhere. Accept it for the bulk, and align where it matters: sample excluded logs by trace ID, force-keep traces for errors (O23).
- **Asynchronous logging drops or blocks.** With `neverBlock=true` a full queue drops events during a logging burst, usually during an incident; with blocking it stalls request threads (O25). Size the queue, monitor drops, prefer dropping low levels.
- **Mutable or missing versions.** `version=latest`, or a version set at build but not updated on rollback, makes deployment comparison wrong. Derive the tag from the image digest or build ID that is actually running.
- **Sensitive data in structured fields.** Structured logging makes it easy to add fields, including personal data and tokens. Add field-level redaction in the encoder and Sensitive Data Scanner rules, and review in code review.
- **Label drift.** Labels on the Deployment but not on the pod template, or different values, produce half-tagged telemetry. Validate both in policy.

### Follow-ups

**1.** *Which identifiers must be common across metrics, traces and logs?* Two groups. Resource identity on everything: `service` (one canonical name from the service catalogue), `env`, `version`, and the infrastructure coordinates that locate the instance: host, cluster, namespace, pod, container, region or zone, plus `team` for ownership and cost. Request identity on traces and logs: trace ID and span ID, and where relevant a business correlation ID (order ID, tenant ID, a request ID returned to the client in a response header so that a customer can quote it). Metrics cannot carry per-request IDs (cardinality, O24); they connect through the resource tags and time, and through exemplars where the stack supports them. Names and value spellings must be identical: `prod` and `production` are different values.

**2.** *How do trace identifiers get into logs?* Through the logging context. The tracer's instrumentation hooks span activation and writes the IDs into the MDC (`dd.trace_id`, `dd.span_id`; with OpenTelemetry instrumentation the keys are `trace_id`, `span_id`, `trace_flags`); the log layout or JSON encoder emits MDC entries with each event; the log pipeline maps the field to the event's trace ID. It is automatic with dd-trace-java and JSON logs in current versions. It is manual in three cases: text layouts (add `%X{...}` to the pattern), threads without an active span (use the correlation API or fix propagation), and languages or frameworks without an integration. Because MDC is thread-bound, reactive code needs the framework's context bridging, which the agent's integrations provide for supported libraries.

**3.** *What does structured logging change?* A log line stops being a sentence for a person and becomes an event with typed fields for a machine, with the message as one field. That gives: exact filters and aggregations without regular expressions; stable parsing when wording changes; stack traces as one event; cheap generation of metrics from logs; reliable trace linkage; and the ability to enforce a schema (required fields, reserved names) in CI. It also changes developer practice: log one event per meaningful outcome with the relevant IDs as fields, rather than many narrative lines, which reduces volume. Costs: a console format that needs tooling to read, and discipline about field names and types (a field that is a number in one service and a string in another causes indexing conflicts).

**4.** *How do you tie telemetry to deployments?* Stamp every signal with an immutable `version` that identifies the build (the image tag or digest, containing the commit), set from the deployment itself. Record the commit and repository URL too (Datadog source code integration uses `git.commit.sha` and `git.repository_url` tags) so a stack frame links to the right source. Emit a deployment event from the pipeline and from the cluster, tagged with service, env and version, and overlay events on dashboards. Use version-aware views: error rate and latency by version during a rollout, new error types first seen in this version, canary comparison against the baseline (O09). Feature-flag changes and configuration changes are deployments for this purpose and should emit the same kind of event (O11, O12).

**5.** *How do you enforce the conventions across 300 services?* Make the compliant path the default and the non-compliant path fail early. A shared starter (Spring Boot starter and base image) that brings the agent, the JSON encoder, common tags and the log schema; services get correlation by depending on it. Deployment templates that set labels from pipeline variables, so teams never type them. An admission policy that rejects workloads without the three labels on the pod template or with a `version` of `latest` (Kyverno or OPA Gatekeeper). CI checks: a test in the starter's verification suite that boots the service, makes a request and asserts one JSON log line with a non-zero trace ID; a lint for the service name against the catalogue. A scorecard per service in the service catalogue (Datadog Software Catalog scorecards or an internal equivalent) showing tag coverage, percentage of logs with trace IDs, JSON share and version presence, reviewed by team. Documentation exists, but nothing depends on anyone reading it.

### What a weak answer misses

- It says "add trace IDs to logs" and stops, ignoring the resource identity that links metrics and infrastructure views.
- It does not explain the mechanism (thread-bound MDC populated on span activation), so it cannot explain missing IDs on asynchronous paths.
- It leaves the version out, so "what changed" stays unanswerable.
- It relies on a wiki page and goodwill for 300 services instead of defaults, policy and checks.
- It ignores the migration cost of renaming services and the mismatch between sampled traces and logs.

Related: O22 (propagation; uncorrelated logs are a symptom), O23 (sampling alignment), O24 (identifiers belong in logs and spans, not metric tags), O27 (OpenTelemetry resource attributes), O31 (tag choice), O40 (paved path and scorecards), O09 and O12 (version comparison and rollback).

---

## O27 — Vendor agent or OpenTelemetry?

### The 60-second answer

"Vendor agent or OpenTelemetry" is a false binary, and last month's incident is not evidence for either side: any bytecode-instrumenting agent, Datadog's or OpenTelemetry's, can add latency or break start-up on upgrade if it floats to the latest version with no canary. So I would make two recommendations. First, fix the actual failure now: pin agent versions, upgrade them through the same progressive rollout as any dependency, with a start-up and latency check. Second, separate the layers of lock-in and standardise the ones that are expensive to change later. Code that we write (custom spans, attributes, metrics) should use the OpenTelemetry API and semantic conventions, which the Datadog tracer accepts; that removes lock-in from our source code at almost no cost. Auto-instrumentation and the export path stay on the Datadog agent for now, because that is where backend features we use (continuous profiling linked to spans, runtime security, Dynamic Instrumentation, Data Streams Monitoring, unsampled trace statistics) are best supported, and because running a Collector tier is real operational work. I would run OpenTelemetry end to end on a few services to keep the option proven, and write down the conditions that would trigger a full move: a second backend, a contract or cost change, a feature gap closing, or a runtime the vendor agent does not cover. Dashboards, monitors and people's query habits are the largest lock-in, and OpenTelemetry does not remove that.

### Mechanism from first principles

**The layers.** Telemetry flows through five separable layers; lock-in differs at each.

```
 (1) instrumentation API      what application code calls: span.setAttribute(...), counter.add(1)
 (2) instrumentation impl     auto-instrumentation agent / SDK that creates spans for HTTP, JDBC, Kafka ...
 (3) wire protocol            how telemetry leaves the process: Datadog agent protocol, OTLP
 (4) pipeline                 Datadog Agent, OpenTelemetry Collector (agent and/or gateway): batching, enrichment, sampling
 (5) backend                  storage, query language, dashboards, monitors, SLOs, correlation features
```

OpenTelemetry (OTel) is a specification and a set of implementations for layers 1 to 4: an API, an SDK, auto-instrumentation agents (a Java agent among them), the OpenTelemetry Protocol (OTLP), the Collector, and semantic conventions (standard attribute names such as `http.request.method`, `db.system`). It deliberately has no layer 5.

**How a Java agent works, and why upgrades hurt.** Both `dd-java-agent.jar` and `opentelemetry-javaagent.jar` attach with `-javaagent`, register a class-file transformer, and rewrite the bytecode of known library classes as they load to insert span creation and context propagation. Three consequences follow from the mechanism:

- *Start-up cost and risk.* Every loaded class passes through type matching; instrumentation for a new library version may fail to match or may match incorrectly, and a new default integration may touch a class the application loads early. That is how an upgrade breaks start-up.
- *Per-request overhead.* Each instrumented call allocates span objects, reads clocks, writes tags and serialises on a background thread. A new version that enables an additional integration by default (more spans per request), turns on a product such as profiling or security analysis by default, or changes a hot-path implementation, shows up as added latency. Eight per cent on one service is typical of "more spans per request on a service that makes many small calls".
- *Coupling to library internals.* Instrumentation targets specific versions of Spring, Netty, JDBC drivers. Upgrading either side can change behaviour.

None of that is specific to the vendor. Moving to the OpenTelemetry Java agent keeps all three risks and adds the Collector.

**What Datadog accepts.** At the time of writing: the Datadog tracer implements the OpenTelemetry tracing API (`dd.trace.otel.enabled=true` in dd-trace-java 1.24.0 and later), so layer 1 can be OTel while layers 2 to 4 stay Datadog. OTLP can be sent to the Datadog Agent (OTLP ingest on ports 4317 for gRPC and 4318 for HTTP; traces and metrics by default, logs opt-in), or to an OpenTelemetry Collector with the Datadog exporter, or directly to an OTLP intake endpoint. The features available differ by path: products that depend on the Datadog SDK inside the process (Continuous Profiler and its span linkage, App and API Protection, Dynamic Instrumentation, Data Streams Monitoring, some Database Monitoring correlation) are unavailable or limited with a pure OTel SDK, and trace statistics may be computed from sampled data on some paths. This matrix changes; check Datadog's OpenTelemetry compatibility page before deciding.

**Where the real lock-in is.** Count the assets: N custom instrumentation call sites (layer 1), agent configuration per service (2 to 4), and at layer 5 hundreds of dashboards, monitors and SLO definitions in the vendor's query language, runbooks with vendor links, and the team's fluency. Layers 1 to 4 can be replaced by configuration and a library change. Layer 5 is a migration project measured in quarters. OpenTelemetry reduces the cost of switching at 1 to 4 and leaves 5 as it is, apart from the benefit of consistent attribute names.

### Diagnosis

Evidence to gather before recommending.

1. **Root-cause last month's two failures.** For the 8% regression: compare spans per request before and after (`trace.*.hits` by operation name per request, or count spans in sample traces), the tracer's start-up configuration dump between versions (new integrations, products enabled), CPU profile and allocation rate before and after (J39), and the release notes. For the start-up failure: the exception and the class being transformed; reproduce with the old and new agent, and with the suspect integration disabled (`-Ddd.integration.<name>.enabled=false`). The outcome is usually specific and fixable, and shows what an upgrade test must check.

2. **Inventory of lock-in by layer.**

```bash
# Layer 1: vendor API usage in source
git grep -lE "import (datadog\.trace\.api|io\.opentracing)" -- '*.java' | wc -l
git grep -cE "@Trace\b|GlobalTracer\.get\(\)" -- '*.java' | awk -F: '{s+=$2} END {print s}'
# Layer 2-4: how the agent version is chosen
git grep -nE "dd-java-agent(-[0-9.]+)?\.jar|dd-lib-java-init:" -- '*Dockerfile*' '*.yaml' '*.yml'
```

   Layer 5: counts of dashboards, monitors, SLOs and notebooks from the API; which Datadog products are in real use (profiler sessions opened in incidents, Dynamic Instrumentation probes, security signals).

3. **Feature-gap test, not a reading exercise.** Take two representative services (one HTTP and database, one Kafka-heavy). Run them in a staging environment with (a) the Datadog agent, (b) the OpenTelemetry Java agent exporting OTLP to the Datadog Agent or a Collector. Compare: span coverage for the libraries in use, trace metrics accuracy, log correlation, which UI features light up, overhead (p50 and p99 latency, CPU, allocation, start-up time) under the same load.

4. **Cost of a Collector tier.** Estimate span and metric throughput, size a gateway (CPU, memory, replicas across zones), and count the operational work: upgrades roughly monthly upstream, configuration management, monitoring, on-call.

5. **Strategic drivers.** Is a second backend plausible (cost negotiation, a data-residency requirement, an acquisition)? Are there runtimes the vendor agent does not serve? Is there a platform team able to own the pipeline?

### Fix

**Recommended design: open at the edges we own, vendor where it earns its place, versions under control.**

*1. Custom instrumentation on the OpenTelemetry API.* Dependency: `io.opentelemetry:opentelemetry-api` only (no SDK; the agent supplies the implementation). Run with `-Ddd.trace.otel.enabled=true`.

```java
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;

public class RoutingService {
    private static final Tracer TRACER = GlobalOpenTelemetry.getTracer("com.example.routing", "1.0.0");

    public Route choose(Payment p) {
        Span span = TRACER.spanBuilder("routing.choose").startSpan();
        try (Scope ignored = span.makeCurrent()) {
            span.setAttribute("payment.method", p.method());           // our convention, documented once
            Route r = decide(p);
            span.setAttribute("routing.provider", r.provider());
            return r;
        } catch (RuntimeException e) {
            span.recordException(e);
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
```

The same code runs unchanged under the OpenTelemetry Java agent. Application metrics already go through Micrometer, which is itself a neutral facade with registries for Datadog, OTLP and Prometheus. A lint rule forbids new imports of `datadog.trace.api.*` and `io.opentracing.*` outside the shared library; existing uses migrate opportunistically.

*2. Agent versions pinned and rolled out progressively.* Never `latest`. Bake the agent into the base image at a fixed version, or with library injection pin it per workload:

```dockerfile
# Base image owned by the platform team; the version is a reviewed, automated bump (Renovate/Dependabot)
ARG DD_JAVA_AGENT_VERSION=1.44.1
ADD --chmod=644 https://repo1.maven.org/maven2/com/datadoghq/dd-java-agent/${DD_JAVA_AGENT_VERSION}/dd-java-agent-${DD_JAVA_AGENT_VERSION}.jar \
    /opt/datadog/dd-java-agent.jar
# verify the checksum in the build; fail if it does not match the pinned value
```

```yaml
# Kubernetes library injection alternative: pin, do not float
metadata:
  labels:
    admission.datadoghq.com/enabled: "true"
  annotations:
    admission.datadoghq.com/java-lib.version: "v1.44.1"
```

(The version numbers are placeholders; use a current release.) Rollout rings: platform team's own services, then a canary set covering each framework family in use, then a percentage of each remaining service's pods with automatic comparison of start-up success, p99 latency, CPU and spans per request against the previous agent (O09), then everything. A kill switch per product and integration (`DD_PROFILING_ENABLED`, `DD_INTEGRATION_<NAME>_ENABLED`, and as a last resort `DD_TRACE_ENABLED=false`) is documented in the runbook. The Datadog Agent on the nodes is versioned the same way.

*3. A proven OTLP path, small.* Enable OTLP ingest in the Datadog Agent so that services which cannot use the vendor tracer (an unsupported runtime, third-party software that emits OTLP) are first-class:

```yaml
# datadog.yaml (or the Helm equivalent datadog.otlp.receiver.protocols.grpc.enabled: true)
otlp_config:
  receiver:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
  logs:
    enabled: false          # off by default to avoid unexpected log billing
```

Services on this path set resource attributes that map to unified tags: `OTEL_RESOURCE_ATTRIBUTES=service.name=orders-api,deployment.environment.name=prod,service.version=2026.11.30-4f2a91c` (O26).

*4. If and when a Collector gateway is justified*, its configuration is code, with memory protection and unsampled trace metrics:

```yaml
receivers:
  otlp:
    protocols: { grpc: { endpoint: 0.0.0.0:4317 }, http: { endpoint: 0.0.0.0:4318 } }
processors:
  memory_limiter: { check_interval: 1s, limit_percentage: 80, spike_limit_percentage: 20 }
  batch: { timeout: 10s }
connectors:
  datadog/connector: {}            # computes APM stats from all spans before any sampling
exporters:
  datadog:
    api: { key: "${env:DD_API_KEY}", site: datadoghq.com }
service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter, batch]
      exporters: [datadog/connector, datadog]
    metrics:
      receivers: [otlp, datadog/connector]
      processors: [memory_limiter, batch]
      exporters: [datadog]
```

*5. Written exit conditions and a yearly review* (follow-up 5).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| All vendor (agent, vendor API, vendor pipeline) | Most features, least to operate, one support contact | Vendor API in source; switching means touching code; agent behaviour is the vendor's roadmap | Small teams with no plausible second backend |
| Vendor agent + OpenTelemetry API for custom code | Source code is portable; features retained; nothing new to run | Two concepts to explain; some OTel API features depend on tracer version | Recommended default here |
| OTel SDK/agent exporting OTLP to the Datadog Agent | Vendor-neutral instrumentation; no separate Collector | Loses or limits SDK-dependent features (profiler linkage, security, Dynamic Instrumentation, Data Streams); coverage differences per library | Runtimes without a good vendor tracer; pilot services |
| OTel SDK + Collector gateway + Datadog exporter | Full control of the pipeline: routing, redaction, tail sampling, dual-shipping | A stateful, critical tier to run and upgrade; same feature limits as above | Multi-backend needs, tail sampling, strict data-control requirements |
| Full OTel with a different or additional backend | Leverage in negotiation; best-of-breed per signal | Layer 5 migration: dashboards, monitors, habits; a long project | When a strategic trigger is real, not hypothetical |

### How the fix itself can fail

- **Pinned means stale.** A pinned agent that nobody bumps misses security fixes and support for new framework versions; later upgrades become big jumps. Automate the bump as pull requests on a monthly cadence with the canary pipeline as the gate.
- **The hybrid confuses people.** Mixed spans from the vendor API and the OTel API in one service work, but mixing the OTel SDK with the vendor agent in one process produces two context mechanisms and broken traces. Rule: API dependency only, never the SDK alongside the vendor agent.
- **Semantic-convention drift.** OTel conventions have changed names between versions (for example HTTP attributes); dashboards keyed on attribute names break. Pin convention versions in the shared library and translate in one place.
- **Feature assumptions go out of date.** The compatibility matrix moves in both directions. Re-run the pilot comparison yearly rather than relying on memory.
- **Collector as a single point of failure.** A gateway that is down, out of memory or misconfigured drops all telemetry at the moment it is needed. Run it across zones, with `memory_limiter`, queueing and retries on exporters, its own monitoring, and alerts that do not flow through itself.
- **Canary passes, fleet fails.** The canary set does not include the framework combination that breaks. Choose canaries by dependency inventory (O20's bill of materials helps) and keep the percentage stage.

### Follow-ups

**1.** *What is actually locked in: instrumentation, data format, backend features?* In increasing order of cost to change. The data format on the wire is the least locked: OTLP is accepted by the vendor, and the vendor's own protocol is an internal detail between tracer and Agent. Auto-instrumentation is replaceable by swapping one agent jar and its configuration, at the price of coverage and naming differences that ripple into dashboards. Custom instrumentation in source code is locked to whichever API it calls, which is why moving it to the OpenTelemetry API is the cheap, high-value step. Backend features are the strongest lock: proprietary products that need the vendor SDK in-process, the query language, dashboards, monitors, SLOs, integrations with paging and incident tooling, historical data, and operator knowledge. An honest assessment says most of the lock-in is at the backend and is the result of getting value from it.

**2.** *What are the options between "all vendor" and "all OpenTelemetry"?* A spectrum: (a) vendor agent with the OpenTelemetry API for custom spans; (b) the same plus OpenTelemetry semantic conventions for attribute names and Micrometer for metrics; (c) vendor agent for most services with OTLP ingest for the ones it does not suit; (d) OpenTelemetry SDK or agent in the application exporting OTLP to the vendor's Agent, keeping host and container collection on the vendor Agent; (e) OpenTelemetry Collector as agent and gateway with the vendor exporter, possibly the vendor's own Collector distribution; (f) the same with a second exporter for dual shipping. Each step to the right trades backend-specific features and simplicity for control and portability. Different signals can sit at different points: for example OTLP metrics from Micrometer while traces stay on the vendor agent.

**3.** *What does a collector tier add and cost?* It adds a control point outside the application: receive in several formats, enrich with infrastructure metadata, redact sensitive attributes, filter and drop for cost (O24), tail-sample (O23), batch and retry, and route to one or several backends without touching services. Deployed per node (daemonset or sidecar) it offloads export work from the application quickly and adds local metadata; as a gateway it centralises credentials and policy. It costs compute proportional to telemetry volume, a new failure domain in the telemetry path (back-pressure, memory exhaustion, data loss on restart unless persistent queues are used), configuration that is powerful and easy to get wrong, frequent upstream releases to track, capacity planning for stateful processors, and an owning team with on-call. It should be adopted for a capability that is needed, not as a default.

**4.** *How should agent versions be managed?* As a production dependency with elevated privileges, because it rewrites bytecode in every service. Pin an exact version in the base image or injection annotation; record it in the software bill of materials. Subscribe to release notes; a bot proposes bumps. Test each bump against a compatibility suite: sample applications for each framework family start, serve traffic, emit expected spans, and stay within latency, CPU, allocation and start-up budgets relative to the previous version. Roll out in rings with automatic comparison and abort, never fleet-wide in one step, never coupled with an application release in the same deploy (so that a regression is attributable). Keep rollback one configuration change away, and keep per-integration and per-product switches documented. Apply the same to the node Agent and to the Collector.

**5.** *How would you migrate, if at all?* Not now, as a wholesale move. Now: the API standardisation and version control above, plus a small permanent OTel pilot. A full migration is triggered by a concrete condition: a second backend is required; pricing changes make the cost model clearly better elsewhere; the feature gap for SDK-dependent products closes or we stop using them; or a major runtime is poorly served by the vendor tracer. If triggered, sequence it by layer and by risk: (1) inventory and freeze new vendor-API use; (2) stand up Collectors and dual-ship from pilot services; (3) reach attribute and metric-name parity, translating in the Collector so existing dashboards keep working; (4) move services in waves by framework family, each wave validated by automated comparison of trace metrics, span coverage and overhead between old and new paths; (5) only then consider changing backends, migrating monitors and SLOs first (they protect production), dashboards next, and running both backends in parallel through at least one incident cycle. Keep a rollback at each wave. Budget it as a multi-quarter programme with a named owner.

### What a weak answer misses

- It treats the incident as an argument for OpenTelemetry, when an unpinned OpenTelemetry agent would fail the same way.
- It does not separate API, instrumentation, protocol, pipeline and backend, so "lock-in" stays a slogan.
- It ignores that the largest lock-in is dashboards, monitors and habits, which OpenTelemetry does not move.
- It adopts a Collector tier without naming the capability that justifies operating it.
- It gives no conditions under which the recommendation would change.

Related: O22 (propagation formats in mixed fleets), O23 (tail sampling needs a Collector), O24 (pipeline-side cost control), O26 (resource attributes and unified tags), O08 (the same "migrate or fix" reasoning for CI), O20 (inventory of what runs where), O40 (paved path).

---

## O28 — The dashboard says 120 ms; customers say two seconds

### The 60-second answer

The dashboard computes a number that has no meaning: the average of 200 per-host p99 values, each itself computed over a 10-second window. Percentiles are order statistics, not sums, so they cannot be averaged, across hosts or across time; the average of p99s is not the p99 of anything. Here it also weights every host equally, so three overloaded hosts producing nearly all the slow requests contribute 3/200 of the result. With 197 hosts at about 90 ms and three at about 2.1 s the average is (197 x 90 + 3 x 2,100) / 200 = 120 ms, which is the dashboard's figure, while more than 1% of all requests take over two seconds, so the true fleet p99 is over two seconds. The correct method keeps the distribution, not the percentile: each host records a mergeable summary (a bucketed histogram or a sketch such as DDSketch), summaries are merged across hosts and time, and the percentile is computed from the merged distribution. In Datadog that is a distribution metric; in Prometheus it is `histogram_quantile` over summed bucket rates. I would also measure where the customer is (load balancer or edge, which includes queueing the application never sees), show per-host outliers, and define the indicator as "fraction of requests under 300 ms", which is a ratio of counts and aggregates correctly by construction.

### Mechanism from first principles

**Why the arithmetic fails.** The p99 of a set is the value below which 99% of the observations fall. To find it for the union of two sets you need to know how the observations of both are distributed around the candidate value; the two p99 values alone do not contain that.

```
Host A: 10,000 requests, all 90 ms                    p99(A) = 90 ms
Host B: 10,000 requests, 60% take 2,100 ms            p99(B) = 2,100 ms
Union:  20,000 requests, 6,000 of them at 2,100 ms    p99(A u B) = 2,100 ms     (30% are slow)
average of p99s = 1,095 ms   <- describes neither host nor the union
```

Change host B to 100 requests and the union's p99 becomes 90 ms while the average of p99s is still 1,095 ms. The result depends on counts and shapes that the per-host percentile has thrown away.

**The scenario's numbers.** Take 3,000 requests per second across 200 hosts (15 per host per second).

```
197 healthy hosts: p99 about 90 ms
  3 overloaded hosts: 80% of their requests take more than 2 s
slow requests  = 3 x 15 x 0.8 = 36 per second = 1.2% of 3,000     (about 3.1 million per day)
true fleet p99 > 2 s          (more than 1% of requests exceed 2 s)
true fleet p95 about 85 ms    (the problem is invisible at p95)
dashboard      = (197 x 90 + 3 x 2,100) / 200 = 120 ms
```

**The time dimension has the same defect.** Each host computes a p99 over a 10 s window: 150 samples, so the "p99" is the second-largest value in the window, a noisy statistic. The reporter sends that as a gauge. The dashboard then shows a five-minute or one-hour graph where each pixel is the average of many such gauges (the default time rollup of a gauge is an average). Averaging thirty 10-second p99s is not the five-minute p99. A burst that makes one window's p99 5 s is diluted by 29 quiet windows.

**What can be aggregated.** Counts and sums are additive. So the fix is to represent the distribution as counts:

```
Bucketed histogram (Prometheus style): cumulative counters per upper bound "le"
   le=0.05: 2,410,000   le=0.1: 2,930,000   le=0.25: 2,960,000   le=1: 2,963,000   le=2.5: 2,990,000   le=+Inf: 3,000,000
   merge = add the counters bucket by bucket across hosts; rate() over time; then interpolate the quantile

DDSketch: buckets with geometrically growing bounds  gamma^i,  gamma = (1 + a) / (1 - a)
   relative accuracy a = 1%  ->  gamma = 1.0202; a value v goes to bucket ceil(log_gamma(v))
   any quantile is returned within +/- 1% of the true value (2 s reported as 1.98-2.02 s)
   covering 1 ms to 1 hour needs ln(3.6e6) / ln(1.0202) = about 755 buckets, most of them empty and not stored
   merge = add bucket counts  (exactly mergeable, same error guarantee after merging)
```

A Datadog DISTRIBUTION metric sends the raw values (or an Agent-side sketch) and the backend merges sketches across all hosts and over the query's time range before computing the percentile. That is the difference from the Agent's HISTOGRAM metric type and from client-computed percentiles, which are calculated per host and per flush interval and reported as separate gauges.

**What else hides the slow requests.** The application's timer starts when the handler starts. A request that waited 1.5 s in the load balancer's queue, the kernel's accept queue or the server's thread-pool queue (O25) is recorded as fast. The overloaded hosts are exactly where that queueing occurs, so in-process measurement under-reports most where it matters. This is the service-side form of coordinated omission (follow-up 4).

### Diagnosis

1. **Read the dashboard query.** Something like `avg:checkout.latency.p99{env:prod}`: a gauge named after a percentile, aggregated with `avg` across hosts. That alone establishes the defect. Check the metric's type in Metrics Summary (gauge, not distribution) and how the application produces it (Micrometer `publishPercentiles(0.99)`, a Dropwizard reservoir, a hand-rolled window).

2. **Look at the per-host series.** `max:checkout.latency.p99{env:prod} by {host}` as a top list: three hosts at about 2 s, the rest near 90 ms. `max` across hosts would at least have shown the problem (though `max` of p99s is not the fleet p99 either).

3. **Get the truth from a correctly aggregated or raw source.** Load-balancer access logs contain one duration per request:

```
# Datadog Log Explorer (ALB/NGINX logs), measure = duration, aggregation = pc99, group by nothing, then by backend host
source:nginx @http.url_details.path:/checkout*            -> pc99(@duration) = 2.3 s
source:nginx @duration:>2000000000                        -> count by @network.destination.ip : 3 backends hold >90%
```

   Or APM trace metrics, which are distributions computed on all requests: `p99:trace.servlet.request{service:checkout,env:prod}` versus the same `by {host}`.

4. **Compare measurement points.** For the same minute, compare load-balancer p99 with application p99 on one overloaded host. A gap (load balancer 2.3 s, application 600 ms) is time outside the handler: queueing or network.

5. **Find why three hosts are overloaded** (a separate thread): uneven load balancing (long-lived connections, N-series), noisy neighbours, CPU throttling, a bad node, a hot partition. `sum:trace.servlet.request.hits{service:checkout} by {host}.as_rate()` shows whether they receive more traffic.

### Fix

**Immediate.** Replace the widget with a correctly aggregated source that already exists: the APM distribution (`p99:trace.servlet.request{service:checkout,env:prod}`) and the load-balancer latency. Add the per-host top list. Take the three hosts out of rotation or fix their load. Tell stakeholders that the historical p99 on the old dashboard was not valid.

**Durable: emit distributions.** With the DogStatsD client directly:

```java
import com.timgroup.statsd.NonBlockingStatsDClientBuilder;
import com.timgroup.statsd.StatsDClient;

StatsDClient statsd = new NonBlockingStatsDClientBuilder()
        .prefix("checkout").hostname("localhost").port(8125).build();

long start = System.nanoTime();
try {
    handle(request);
} finally {
    double seconds = (System.nanoTime() - start) / 1e9;
    // DISTRIBUTION: aggregated server-side across hosts with DDSketch
    statsd.recordDistributionValue("request.duration", seconds,
            "endpoint:" + routeTemplate, "status_class:" + statusClass);
}
```

With Micrometer (the usual choice in Spring Boot), publish a histogram, not client-side percentiles:

```java
// Wrong for fleet views: computed in-process per instance, published as gauges, not aggregable
Timer.builder("checkout.request.duration").publishPercentiles(0.95, 0.99).register(registry);

// Right: publish the histogram and let the backend compute percentiles over the merged data
Timer.builder("checkout.request.duration")
     .tag("endpoint", routeTemplate)
     .publishPercentileHistogram()
     .serviceLevelObjectives(Duration.ofMillis(300), Duration.ofSeconds(1), Duration.ofSeconds(2))  // exact buckets at the thresholds you alert on
     .minimumExpectedValue(Duration.ofMillis(1))
     .maximumExpectedValue(Duration.ofSeconds(30))
     .register(registry);
```

```properties
# Spring Boot: the same for the built-in HTTP server timer
management.metrics.distribution.percentiles-histogram.http.server.requests=true
management.metrics.distribution.slo.http.server.requests=300ms,1s,2s
```

How the histogram reaches the backend depends on the registry: the Prometheus and OTLP registries export buckets; with the StatsD registry in Datadog flavour, timers with a percentile histogram are sent as DogStatsD distributions in recent Micrometer versions (verify for your version; the Datadog API registry behaves differently). Then enable percentile aggregations on the distribution metric in Datadog (they are off by default and count as additional custom metrics, O24), and restrict its tags to those queried.

In a Prometheus-compatible stack the correct query sums bucket rates before taking the quantile:

```
histogram_quantile(0.99, sum by (le) (rate(http_server_requests_seconds_bucket{service="checkout"}[5m])))
# never:  avg(http_server_requests_seconds{quantile="0.99"})
```

**Define the indicator as a ratio.** "Fraction of requests faster than 300 ms" is good-count over total-count; both are additive, so it is correct across hosts and any time window, and it is what an SLO needs (O34):

```
# Datadog: threshold query on a distribution (verify the exact syntax for your account)
count(v: v<0.3):checkout.request.duration{env:prod}.as_count() / count:checkout.request.duration{env:prod}.as_count()
# Prometheus
sum(rate(http_server_requests_seconds_bucket{le="0.3"}[5m])) / sum(rate(http_server_requests_seconds_count[5m]))
```

**Measure at the edge too.** Put load-balancer latency (target response time and total time) next to the application's, as distributions, and alert on the edge figure.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Client-side percentiles (gauges) | Cheap; exact for one instance and one window | Cannot be aggregated across hosts or time; misleading on dashboards | Debugging a single instance only |
| Fixed-bucket histogram | Simple, additive, standard; exact counts at bucket bounds | Quantile error up to the bucket width; one series per bucket per tag combination; bounds must be chosen in advance | Prometheus stacks; SLO thresholds known in advance |
| Exponential / native histograms | Relative-error accuracy without choosing bounds; compact | Newer; needs backend and client support | OpenTelemetry and recent Prometheus |
| Sketch (DDSketch) / Datadog distribution | Mergeable, bounded relative error at every quantile, wide range | Vendor billing per aggregation (five base, five more with percentiles); raw values sent to the Agent | Datadog; fleet-wide percentiles |
| HdrHistogram in-process | Very accurate, fixed memory, coordinated-omission correction | Mergeable only if you ship the histograms; a library, not a pipeline | Load tests and benchmarks, latency-critical components |
| Percentile from logs or spans | Exact, any dimension after the fact | Expensive at volume; subject to sampling and retention | Investigation, validation of metrics |
| Ratio under threshold (good/total) | Additive, exact, directly an SLO | Says nothing about how bad the bad ones are; threshold fixed | Indicators and alerts, alongside percentiles for diagnosis |

### How the fix itself can fail

- **Cost and cardinality.** A histogram multiplies series by the number of buckets; a distribution with percentiles counts ten times per tag combination. With an `endpoint` and `host` tag this is significant. Drop `host` from the fleet metric (keep a separate per-host view with fewer tags) and bound tags (O24).
- **Bucket bounds in the wrong place.** With buckets at 1 s and 2.5 s, a p99 of 2.1 s is reported as an interpolated guess between them. Put explicit boundaries at the thresholds you care about, or use relative-error histograms.
- **Low sample counts.** A p99 over 50 requests is the largest value. At night or for low-traffic endpoints, percentiles jump; use longer windows, or the ratio indicator with minimum-volume conditions (O35).
- **Still measuring in the wrong place.** A perfect distribution of handler time continues to miss queueing. Keep the edge measurement and reconcile the two.
- **Names collide.** Changing a metric's type under the same name confuses history and monitors. Introduce a new metric name, migrate monitors and dashboards, then retire the old one.
- **Percentiles of percentiles reappear.** Someone builds a roll-up dashboard averaging service p99s into a "platform p99". Provide the ratio indicator for roll-ups, which can be legitimately combined by summing counts.

### Follow-ups

**1.** *Why can percentiles not be averaged?* Because a percentile is a position in a sorted sequence, a non-linear function of the data, and averaging is only valid for quantities that are linear in the observations (sums, counts, and means when weighted by count). Two populations with the same p99 can have entirely different tails; two with different p99s can combine into a population whose p99 equals either one or something else, depending on their sizes and shapes. Unweighted averaging across hosts also gives a host with ten requests the same weight as one with ten thousand. Weighted averaging does not fix it: the result is still not an order statistic of the union. The same holds across time windows. The only valid operations on already-computed percentiles are to display them individually, or to take a max or min as a rough bound (the fleet p99 is no greater than the largest per-host p99, which bounds but does not locate it).

**2.** *What data structure allows correct aggregation across hosts and time?* One that represents the distribution with additive components. A bucketed histogram: counters per value range; merging is adding counters; quantiles are read by finding the bucket where the cumulative count crosses the rank and interpolating. A quantile sketch: DDSketch (logarithmic buckets, relative-error guarantee, fully mergeable), t-digest (centroids, good tail accuracy, approximately mergeable), HdrHistogram (fixed precision in significant digits, mergeable), KLL (rank-error guarantee). The essential property is mergeability: sketch(A) merged with sketch(B) answers queries about A union B with the same error bound as a sketch built from the union directly. Datadog distributions use DDSketch and merge server-side; OpenTelemetry's exponential histogram is the same idea standardised.

**3.** *What are the accuracy and cost trade-offs of histograms and sketches?* Fixed buckets: error is bounded by bucket width, so accuracy is excellent near boundaries you chose well and poor elsewhere, typically worst in the tail where buckets are widest; cost is one series per bucket per tag combination, so ten to seventy times a simple counter; changing bounds breaks continuity. Relative-error sketches: every quantile within a fixed percentage of the true value across many orders of magnitude, with memory logarithmic in the range, a few hundred small buckets; cost is in transmission and storage of sketches and in vendor pricing per aggregation. Rank-error sketches (KLL, older Greenwald–Khanna) guarantee the rank, which in a long tail can mean a large value error at p99.9. In every case the percentile is an estimate: state the error, do not compare numbers closer than the error, and prefer exact counts (ratio under threshold) for decisions.

**4.** *What else hides the slow requests (coordinated omission, measurement point)?* Coordinated omission, described by Gil Tene: when the thing measuring coordinates with the thing being measured, slow periods are under-sampled. A closed-loop load generator waits for each response before sending the next, so during a 2 s stall it sends one request instead of the thousand it should have, and records one slow sample instead of a thousand delayed ones. In production the analogue is measuring service time and omitting waiting time: the timer starts in the handler, after the accept queue and the thread-pool queue. Also: timeouts and client aborts that never complete are missing from "duration of completed requests"; errors that fail fast pull percentiles down; the in-process window resets and loses the burst; averaging and coarse rollups smooth it; sampling drops it; and health-check or cache-hit traffic dilutes the population. Measure at the edge, include failures and timeouts with their elapsed time, use open-loop load tests with intended-start-time correction (as HdrHistogram and wrk2 do), and segment by endpoint.

**5.** *What should the dashboard show instead?* At the top, the service-level indicator as the customer experiences it: fraction of requests faster than the threshold, from the edge, with the objective line. Then the distribution: p50, p95, p99 and p99.9 from a mergeable source on one graph with a logarithmic axis, or a heatmap of the latency distribution over time, which makes a bimodal population (a fast majority and a 2 s cluster) obvious. Request rate and error rate on the same time axis. A per-host (or per-pod, per-zone) top list of p99 and of slow-request counts, to expose outliers that fleet aggregates hide. Edge-measured versus application-measured latency side by side. Saturation signals that explain latency (O25, O31). Deploy markers (O26). Each graph labelled with its source and aggregation, so that nobody has to guess whether a number is a true percentile.

### What a weak answer misses

- It says "use histograms" without showing why the average of p99s is meaningless, or doing the arithmetic that reproduces 120 ms.
- It fixes aggregation across hosts and forgets the same error across time (rollups of percentile gauges).
- It ignores the measurement point: queueing before the handler and requests that never complete.
- It does not mention accuracy bounds or cost of histograms and sketches.
- It keeps percentiles as the indicator instead of an additive good/total ratio, and omits per-host outlier views.

Related: O25 (queueing invisible to in-process timers), O24 (cost of distributions and tags), O31 (instrumentation plan), O34 and O35 (indicators as ratios, low-traffic handling), O09 (comparing canary and baseline distributions), O32 (measuring from the client side).

---

## O29 — Four hundred pages a week

### The 60-second answer

Four hundred pages a week is one every 25 minutes, and 85% of them ask a human to do nothing. People adapt to that the only way they can, by ignoring the pager, which is why a real outage sat acknowledged for 25 minutes. The alerts are not noisy by accident: every one of them (CPU above 80%, any 5xx spike, disk at 70%, each dependency's health check) describes a possible cause or a resource state, not harm to a user. I would rebuild from one rule: a page means a human must act now because users are being hurt or are about to be. Pages come from a small number of symptom alerts per service, derived from service-level objectives (SLOs) and their error-budget burn rate (O35), plus a few imminent-exhaustion alerts where the symptom would arrive too late. Everything else is demoted: to a ticket if it needs action within days, to a dashboard or an annotation on the symptom alert if it is diagnostic, or deleted. Each remaining alert has an owner, a runbook and a severity. Duplicates and cascades are removed by alerting at the service level, grouping notifications and suppressing dependents. Then I keep it healthy by measuring the alerting itself: pages per shift, the share that were actionable, and a weekly review that fixes or deletes the worst offenders. A reasonable target is at most two paging incidents per on-call shift, which is the figure Google's SRE practice uses.

### Mechanism from first principles

**The arithmetic.**

```
400 pages / week  =  57 per day  =  one every 25 minutes, day and night
85% non-actionable = 340 pages/week that train the responder to ignore the pager
60 actionable / week, many of them duplicates of the same incident

precision of a page = P(action needed | page) = 0.15
target: <= 2 paging incidents per 12-hour shift = <= 28 per week, with precision above 0.8-0.9
```

**Why precision matters more than it seems.** A responder's reaction time and diligence depend on their prior that a page is real. At 15% precision the rational response is to acknowledge and check later; mute rules and "ack bots" appear; the one real page looks the same as the 340 false ones. Alert fatigue is therefore not an attitude problem. It is a correct human estimate of the signal's value. Sleep interruption compounds it: each night page costs far more than its handling time.

**Why these specific alerts are noisy.** Each fires on a condition that is frequently true while users are fine:

| Alert | Why it fires without user harm | What the user-relevant question is |
|---|---|---|
| CPU > 80% | A well-sized, autoscaled service should run hot; batch jobs and GC spike CPU | Are requests slow or failing? Is the service unable to scale further? |
| Any 5xx spike | A brief spike of 20 errors in one minute consumes a negligible share of the error budget; one bad client can cause it | Is the error ratio high enough, for long enough, to threaten the objective? |
| Disk at 70% | 70% of a 2 TB volume growing 1 GB a day is three years from full | When will it be full at the current rate? |
| Dependency health check | Dependencies blip; retries, fallbacks and caches absorb it; ten callers each page for one dependency failure | Are my users affected? If the dependency is down, its owner is paged once |

**Causes are many; symptoms are few.** A service has a handful of ways to hurt users (unavailable, slow, wrong, stale) and thousands of possible causes. Alerting on causes requires enumerating them all (you will miss the new one) and fires on causes that did not produce harm. Alerting on symptoms covers unknown causes and is silent when redundancy works.

```
            causes (hundreds)                         symptoms (few)                 response
  CPU, memory, disk, pool, GC, deploy,     --->   availability, latency,     --->   PAGE (burn rate)
  dependency, certificate, config, queue          correctness, freshness
        |                                                                            ^
        +--> dashboards, links in the symptom alert, tickets for slow problems ------+ context for the responder
        +--> page ONLY for imminent exhaustion that the symptom would report too late
```

**Cascades.** One failure produces many alerts because the same fact is observed from many places: per host (40 pods each alert), per layer (database, then every service using it, then the edge), per signal (error rate, latency, health check, queue depth). Without grouping, an incident is 80 pages, and the first page is rarely the most informative.

### Diagnosis

Treat the alert stream as data.

1. **Export a quarter of pages** from the paging tool (PagerDuty or Opsgenie analytics, or Datadog monitor events) with monitor name, service, time, time to acknowledge, time to resolve, and whether it auto-resolved.

2. **Rank.** A few monitors produce most pages:

```
monitor                                   pages/qtr  auto-resolved<10min  action taken  night share
cpu-high-{host}                              1,480          96%                1%          41%
http-5xx-spike-{service}                     1,120          88%                6%          38%
disk-70pct-{host}                              610           2%                3%          35%
dependency-health-{dep}                        540          91%                4%          40%
...  (the remaining 60 monitors)             1,450
```

   Short auto-resolve with no action is the signature of a non-actionable page. Datadog's monitor quality and notification analytics views, where available, give similar rankings; verify what your plan includes.

3. **Label actionability.** For two weeks, the on-call marks each page: acted (what), no action needed, duplicate of incident X, or should have been a ticket. This gives the 85% figure a breakdown and creates the review habit.

4. **Find duplicates and cascades.** Cluster pages within ten-minute windows; count pages per cluster. Clusters of 20 or more show missing grouping or dependency fan-out.

5. **Check coverage the other way.** List the last year's user-impacting incidents and ask which alert, if any, detected each and how fast. Noisy systems commonly also have gaps (O30). The rebuilt set must detect all of them.

6. **Inventory metadata.** How many monitors have an owner tag, a runbook link, a severity? How many are muted (O30)?

### Fix

**Immediate (week one): stop the harm.**

- Demote the top four noisy monitors from page to a non-paging channel while the replacements are built. This removes most of the 340 without losing information.
- Add one symptom page per critical service if none exists (error ratio and latency at the edge), so that demotion does not create blindness.
- Set escalation: an acknowledged page with the symptom still present after 10 minutes re-notifies and escalates to the secondary. That directly addresses "acknowledged and ignored".

**Durable design.**

*1. Classify every alert by required response.*

| Class | Criterion | Delivery | Examples |
|---|---|---|---|
| Page | User-visible harm now or within hours; a human can act; cannot wait | Pager, 24x7 | Fast error-budget burn; checkout success rate drop; disk full in under 4 hours; certificate expiring in under 48 hours |
| Ticket | Needs action within days; no immediate harm | Queue, business hours | Slow budget burn; disk full in 2 weeks; certificate expiring in 21 days; elevated retries |
| Information | Useful only as context during diagnosis | Dashboard, event overlay, link in the page | CPU, GC time, dependency health, deploy events |
| Delete | Nobody can say what action follows | - | "Load average above 5", duplicated host checks |

*2. Symptom pages from objectives.* The paging condition is the burn rate of the error budget over two windows (derivation in O35). As a Datadog SLO alert or a metric monitor:

```json
{
  "name": "[P1] checkout availability: fast error-budget burn",
  "type": "query alert",
  "query": "sum(last_5m):sum:trace.servlet.request.errors{service:checkout,env:prod}.as_count() / sum:trace.servlet.request.hits{service:checkout,env:prod}.as_count() > 0.0144",
  "message": "{{#is_alert}}Checkout is failing {{value}} of requests (14.4x burn of a 99.9% objective).\nRunbook: https://runbooks.example.com/checkout/availability\nDashboard: https://app.datadoghq.com/dash/checkout\nRecent deploys and dependency status are on the dashboard.\n@pagerduty-checkout{{/is_alert}}\n{{#is_recovery}}Recovered. @pagerduty-checkout{{/is_recovery}}",
  "tags": ["team:checkout", "service:checkout", "severity:page", "runbook:yes"],
  "priority": 1,
  "options": {
    "thresholds": { "critical": 0.0144 },
    "notify_no_data": true,
    "no_data_timeframe": 10,
    "renotify_interval": 10,
    "renotify_statuses": ["alert", "no data"],
    "escalation_message": "Still failing after 10 minutes. Escalating. @pagerduty-checkout-secondary",
    "evaluation_delay": 60
  }
}
```

In practice pair this with the one-hour window in a composite so brief blips do not page (O35), and handle zero traffic explicitly (O30).

*3. Replace threshold-on-level with time-to-exhaustion.* Disk at 70% becomes "predicted full within N days":

```
# Datadog forecast monitor (verify the exact syntax and options for your account)
max(next_1w):forecast(max:system.disk.in_use{env:prod} by {host,device}, 'linear', 1) >= 0.95   -> ticket
max(last_15m):max:system.disk.in_use{env:prod} by {host,device} > 0.95                           -> page (imminent)
```

CPU above 80% is deleted as an alert and kept on the dashboard; what pages is latency or errors, and what tickets is "autoscaler at maximum replicas for 30 minutes".

*4. Group and suppress.*

- Alert on the service, not the host: one monitor grouped `by {service}` (multi alert) rather than `by {host}`; where host grouping is needed, set notification grouping (`notify_by`) to a coarser tag so one notification covers many hosts.
- Composite monitors express dependencies: page for service B's health only if B's symptom monitor is alerting and the shared dependency's monitor is not (`A && !D`, using monitor IDs), so the dependency's owner gets the page and consumers get a notification that links to it.
- In the paging tool, group alerts by service into one incident with a time window, and route by `team` tag.
- Dependency health checks become information on the symptom alert's dashboard. The dependency's own team pages on its own symptoms.

*5. Contract for every alert.* A monitor without `team`, `severity` and a runbook link fails CI. Monitors are code (Terraform), reviewed like code:

```hcl
resource "datadog_monitor" "checkout_latency_burn" {
  name     = "[P1] checkout latency: fast budget burn"
  type     = "query alert"
  query    = "sum(last_5m):(count:checkout.request.duration{env:prod}.as_count() - count(v: v<0.3):checkout.request.duration{env:prod}.as_count()) / count:checkout.request.duration{env:prod}.as_count() > 0.072"
  message  = file("${path.module}/messages/checkout_latency.md")
  priority = 1
  tags     = ["team:checkout", "service:checkout", "severity:page"]

  monitor_thresholds { critical = 0.072 }
  renotify_interval = 10
  notify_no_data    = true
  no_data_timeframe = 10
}
```

(The threshold-query syntax on distributions should be verified for your account; an equivalent uses a metric-based SLO with a burn-rate alert.)

*6. Operate it.* Weekly alert review; monthly report (follow-up 5).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Symptom-only paging | High precision; covers unknown causes; few alerts | Detects after impact begins; needs good indicators at the edge | Default for user-facing services |
| Cause-based pages for imminent exhaustion | Lead time before harm (disk, certificates, quota, replication lag) | Must be tuned to "time to impact", or it becomes noise again | Where failure is abrupt and predictable |
| Burn-rate thresholds | Proportional to harm; ignores blips; catches sustained low-level failure with the slow window | Needs SLOs and enough traffic; harder to explain than "errors > 1%" | Services with objectives (O34, O35) |
| Aggressive grouping and suppression | One incident, one page | Risk of hiding an independent second failure behind the first | Always, with a visible list of suppressed alerts |
| Demote to tickets | Protects sleep; work still tracked | Tickets rot if nobody owns the queue | For slow problems, with a triage owner and service level |
| Delete alerts | Less noise and less maintenance | Fear of losing a signal | When no action can be named; the data remains on dashboards |
| Anomaly detection in place of thresholds | Adapts to seasonality | Opaque, false positives on regime changes (O33) | Volume signals, as tickets or secondary conditions |

### How the fix itself can fail

- **Deleting an alert that was the only detector of something.** Before removal, replay the past year's incidents against the new alert set. Keep demoted alerts running in a non-paging channel for a month and compare.
- **Symptom alerts blind at low traffic or zero traffic.** A ratio with no requests is no data, not zero (O30). Add traffic-absence and synthetic checks.
- **Suppression hides a second failure.** If the database alert suppresses service alerts, a simultaneous unrelated service failure is silent. Suppress notifications, not evaluation; show suppressed alerts in the incident; time-limit suppression.
- **Tickets become the new ignored channel.** Give the ticket queue an owner and a weekly burn-down; alert on ticket age.
- **Thresholds drift back.** After the next incident someone adds a cause alert "just in case". The review process must require the same contract (owner, runbook, action, class) for new alerts.
- **Escalation storms.** Re-notification every 10 minutes during a long, understood incident is itself noise. Allow the incident commander to snooze with an expiry (O38).

### Follow-ups

**1.** *What deserves a page?* A condition that is urgent, actionable and about real harm: users are affected now or will be within the time it takes to respond, a human can do something that software cannot, and waiting until morning makes it materially worse. Each page should be novel enough to need judgement; if the response is a script, automate it and alert only if automation fails. Test each candidate with four questions: what does the user experience; what will the responder do in the first five minutes; what happens if nobody responds for eight hours; has this ever fired without action being needed. Anything that fails these is a ticket, a dashboard panel or nothing. Paging is the scarcest alerting resource, because it spends human attention and sleep.

**2.** *What is the difference between symptom-based and cause-based alerts?* A symptom alert fires on what users or dependent systems experience: requests failing, slow, incorrect, data stale, jobs late. A cause alert fires on an internal condition that may lead to symptoms: CPU, memory, a dependency's health, a replica down. Symptoms are few, stable, and correlate with harm by definition; they catch failure modes nobody anticipated and stay silent when redundancy absorbs a fault. Causes are many and mostly benign individually. So page on symptoms, and use cause signals in three roles: as diagnostic context attached to the symptom page, as tickets for degradation of redundancy (one of three replicas down), and as pages only when they predict imminent, abrupt harm with enough lead time to prevent it (disk full, certificate expiry, quota exhaustion).

**3.** *How do you deal with existing alerts?* With data and in stages, not a big-bang deletion. Inventory and rank by volume and actionability; the top few monitors are most of the pain. For each alert decide page, ticket, information or delete, with the owning team, using the incident history as the test set. Build symptom alerts first so coverage exists before demotion. Demote in bulk the alerts with near-zero action rates. Run the new set in parallel, compare against incidents for a few weeks, then delete. Convert survivors to code with the required metadata. Expect resistance to deletion; "move to a non-paging channel for 30 days, delete if nobody misses it" is the workable compromise. Track the weekly page count publicly so the progress is visible.

**4.** *How do you reduce duplicates and cascades?* At four levels. Definition: alert on aggregates that match the unit of user harm (service, endpoint, region), not on each host or pod. Monitor grouping: multi-alert groups with notification grouping by a coarser tag, so one message lists affected groups. Dependency logic: composite monitors or the paging tool's service dependencies so that an upstream failure produces one page to the upstream owner and informational notices downstream; planned work uses scheduled downtimes with end times (O30). Incident level: the paging tool merges alerts for the same service within a window into one incident; event correlation features cluster related alerts. Also remove multi-signal duplicates: one page for "checkout failing", with latency, errors and health-check status shown inside it.

**5.** *How do you keep it healthy over time?* Make alert load an explicit on-call health metric with an owner. Measure per rotation: paging incidents per shift (target two or fewer), share actionable, night and weekend pages, time to acknowledge, top ten monitors by pages, share of monitors with runbooks, flapping monitors. Review weekly in the on-call handover: every page gets "was it actionable, was it timely, what do we change", and non-actionable pages are fixed, demoted or deleted that week. Set a budget: a rotation exceeding it gets engineering time to reduce toil ahead of feature work, with management backing. Keep monitors in code with CI checks for metadata. Review new alerts like code. Re-validate alerts in game days (O30). Report the trend monthly to leadership alongside incident metrics, because sustained on-call load is an attrition risk.

### What a weak answer misses

- It tunes thresholds (CPU to 90%, disk to 80%) instead of changing what alerts are about.
- It deletes noise without first adding symptom coverage, or without checking past incidents against the new set.
- It ignores the human mechanism: low precision makes ignoring pages rational, so the acknowledged-and-ignored outage is a system outcome.
- It has no answer for cascades beyond "group alerts", and no place for the few legitimate cause-based pages.
- It treats the rebuild as a one-off with no review loop, budget or owner.

Related: O35 (burn-rate arithmetic), O34 (objectives the pages derive from), O30 (missing data, mutes), O33 (anomaly and seasonal detection), O31 (first alerts for a new service), O38 (incident handling), O40 (on-call health in the strategy).

---

## O30 — An outage with no alert

### The 60-second answer

Three monitors failed in three different ways, and all three failures are properties of the monitoring system that nobody was watching. The error-rate monitor divides errors by requests; when the service is completely down there are no requests, the ratio is undefined, the monitor receives no data, and it was configured to ignore that. So the worse the outage, the quieter the monitor. The second monitor was muted by hand for a maintenance window and stayed muted for three weeks because nothing made the mute expire. The third averaged over 30 minutes, so its time to detect was built to be long, and with data points missing during the outage its average was computed over the healthy points that remained. The repair has four parts. Treat missing data as a signal wherever traffic is expected, and alert separately on the absence of expected traffic. Add a detector that does not depend on the service's own telemetry at all: synthetic checks from outside, and business-event volume. Make mutes impossible without an end time, and report on what is muted or in a no-data state. Choose evaluation windows from a detection-time objective. And then test it: an alert is code that runs only in emergencies, so it must be exercised by game days and fault injection, including the path from monitor to pager.

### Mechanism from first principles

**Failure 1: a ratio with a zero denominator.** A metric query returns points only for intervals in which something was reported. When the service is down, neither `errors` nor `requests` has points; even if zeros were filled in, 0/0 is undefined and the point is dropped.

```
time         09:58  09:59  10:00  10:01  ...  10:40  10:41
requests      3120   3080     -      -          -     2900
errors          12     15     -      -          -       14
errors/req   0.004  0.005    (no point)        ...    0.005
monitor       OK     OK    --- NO DATA (configured: ignore) ---   OK
```

The monitor's state machine has three inputs: value above threshold, value below threshold, and no value. "Ignore no data" maps the third to "keep the last status", which was OK. An error-ratio monitor can only detect partial failure. Total failure (process down, load balancer returning errors before the service, DNS, an expired certificate as in O32) removes the denominator, and with it the signal. Telemetry reported by the failing component has the same weakness in general: a dead process reports nothing, and nothing looks the same as quiet.

**Failure 2: a mute with no end.** A mute is state attached to the monitor that suppresses notifications while evaluation continues. A manual mute from the monitor page has no inherent expiry unless one is chosen. The monitor was in alert for 40 minutes, visibly red to anyone who looked, and silent. Nothing in the system treated "muted for three weeks" as an anomaly.

**Failure 3: the window.** Detection time for an averaged condition is arithmetic. If the monitor fires when the average of a signal over window W exceeds threshold T, and the signal jumps from about zero to level L, the average crosses T after

```
t_detect = W x T / L            (for L > T; never, if the points are missing instead of bad)

W = 30 min, T = 5% error ratio:
   L = 100% errors  ->  1.5 min        L = 20%  ->  7.5 min        L = 6%  ->  25 min
   L = 5.5%         ->  27 min         outage with no data points  ->  no detection
```

So a 30-minute average detects total, error-returning failures quickly but is slow for partial ones, and for an outage that produces no points the average is taken over the points that exist, which are the healthy ones before the outage. After 30 minutes the window is empty and the monitor falls into the no-data case. Other window effects: `min` over the window (alert only if every point breaches) is defeated by a single good or missing point; requiring a full window of data skips evaluation when points are sparse; an evaluation delay shifts everything later; and a long recovery threshold hides flapping.

```
detection time = data delay + evaluation window effect + evaluation frequency + notification + human
   40-minute outage, no page:   every term was effectively infinite for this failure mode
```

### Diagnosis

Reconstruct, for each monitor, what it saw and why it stayed silent.

1. **Monitor history.** On each monitor's status page, view the evaluated values and state transitions for the outage window. Monitor 1 shows a gap and a No Data state without notification. Monitor 2 shows an Alert state from 10:02 with a muted indicator. Monitor 3 shows a flat line then a gap.

2. **Read the definitions.**

```bash
curl -s -H "DD-API-KEY: $DD_API_KEY" -H "DD-APPLICATION-KEY: $DD_APP_KEY" \
  "https://api.datadoghq.com/api/v1/monitor/$MONITOR_ID" \
  | jq '{query, options: (.options | {notify_no_data, no_data_timeframe, on_missing_data, require_full_window, evaluation_delay, silenced, renotify_interval})}'
```

   Expect `notify_no_data: false`, a non-empty `silenced` (legacy field) or an active downtime, and a `last_30m` average.

3. **Audit mutes.** Manage Downtimes page; Events explorer with `tags:audit downtime` for who muted what and when; then fleet-wide:

```bash
# Monitors currently muted, and monitors in No Data (search syntax per the Manage Monitors page)
curl -s -G -H "DD-API-KEY: $DD_API_KEY" -H "DD-APPLICATION-KEY: $DD_APP_KEY" \
  "https://api.datadoghq.com/api/v1/monitor/search" --data-urlencode 'query=muted:true' \
  | jq -r '.monitors[] | [.id, .name, .status] | @tsv'
curl -s -G -H "DD-API-KEY: $DD_API_KEY" -H "DD-APPLICATION-KEY: $DD_APP_KEY" \
  "https://api.datadoghq.com/api/v1/monitor/search" --data-urlencode 'query=status:"No Data"' \
  | jq -r '.monitors[] | [.id, .name] | @tsv'
```

   The size of both lists is the measure of how unreliable the monitoring is.

4. **Check for independent detectors.** Were there synthetic tests, load-balancer metrics (which did see the failed or absent requests), business-event counts? If the load balancer recorded 5xx or zero healthy targets and nothing alerted on it, that is a missing monitor, not a missing signal.

5. **Classify the gap for the whole estate.** For each critical service: is there (a) a symptom monitor robust to zero traffic, (b) a traffic-absence monitor, (c) an external probe, (d) no-data handling set deliberately. Report coverage.

### Fix

**Immediate.** Unmute after reviewing every muted monitor with its owner. Turn on no-data notification for the monitors of critical services. Add one external synthetic check per critical endpoint. These three take a day.

**1. Make no data a deliberate decision per monitor.**

| Signal type | Missing data means | Setting |
|---|---|---|
| Continuous traffic expected (edge request rate, heartbeat, host metric) | Something is wrong | Notify on no data, with a timeframe of at least twice the evaluation window |
| Sparse counts (errors, rare events) | Zero occurrences | Evaluate as zero (`.as_count()` sums, `default_zero()`), do not notify on no data |
| Ephemeral groups (pods, autoscaled hosts) | Group ended normally | Do not notify per group; alert on the aggregate; let groups drop out |
| Ratio of counts | Depends on denominator | Guard with a separate traffic monitor; fill the numerator with zero, not the denominator |

For metric monitors the relevant options are `notify_no_data` and `no_data_timeframe`; the newer `on_missing_data` option (`show_no_data`, `show_and_notify_no_data`, `resolve`, `default`) applies to log, event and trace-analytics style monitors at the time of writing, with the default treating empty count queries as zero. In the UI these appear as "Evaluate as zero", "Show last known status", "Show NO DATA", "Show NO DATA and notify" and "Show OK". Verify which applies to each monitor type.

```json
{
  "name": "[P1] checkout error ratio (5m)",
  "type": "query alert",
  "query": "sum(last_5m):default_zero(sum:trace.servlet.request.errors{service:checkout,env:prod}.as_count()) / sum:trace.servlet.request.hits{service:checkout,env:prod}.as_count() > 0.05",
  "message": "{{#is_alert}}Error ratio {{value}}.{{/is_alert}}{{#is_no_data}}No request data for checkout for 10 minutes: the service may be down or unreachable, or telemetry is broken. Check the synthetic test and load balancer.{{/is_no_data}} Runbook: https://runbooks.example.com/checkout @pagerduty-checkout",
  "tags": ["team:checkout", "service:checkout", "severity:page"],
  "options": {
    "thresholds": { "critical": 0.05 },
    "notify_no_data": true,
    "no_data_timeframe": 10,
    "require_full_window": false,
    "renotify_interval": 10,
    "renotify_statuses": ["alert", "no data"]
  }
}
```

**2. Alert on the absence of expected traffic.** A count query treats an empty interval as zero when wrapped appropriately, so "too few requests" fires at zero:

```
# Absolute floor (services with steady traffic)
sum(last_5m):default_zero(sum:trace.servlet.request.hits{service:checkout,env:prod}.as_count()) < 1000

# Relative to the same time last week (seasonal traffic; see O33)
sum(last_10m):default_zero(sum:trace.servlet.request.hits{service:checkout,env:prod}.as_count())
            / week_before(sum:trace.servlet.request.hits{service:checkout,env:prod}.as_count()) < 0.5
```

Prefer a source outside the service: load-balancer request count and healthy-target count (`aws.applicationelb.request_count`, `aws.applicationelb.healthy_host_count`, noting cloud metrics arrive with minutes of delay), and business events (orders completed per minute) measured at a different point in the path.

**3. An independent external probe.** A synthetic test exercises DNS, TLS, the edge and the service from outside, and its result does not depend on the service's telemetry:

```hcl
resource "datadog_synthetics_test" "checkout_health" {
  name      = "checkout: create-cart journey (API)"
  type      = "api"
  subtype   = "http"
  status    = "live"
  locations = ["aws:eu-west-1", "aws:us-east-1", "aws:ap-southeast-1"]
  message   = "Checkout probe failing from multiple locations. Runbook: https://runbooks.example.com/checkout @pagerduty-checkout"
  tags      = ["team:checkout", "service:checkout", "severity:page"]

  request_definition {
    method = "GET"
    url    = "https://api.example.com/checkout/health/deep"
  }
  assertion {
    type     = "statusCode"
    operator = "is"
    target   = "200"
  }
  assertion {
    type     = "responseTime"
    operator = "lessThan"
    target   = "2000"
  }
  options_list {
    tick_every          = 60
    min_location_failed = 2          # avoid paging for one probe location's network problem
    min_failure_duration = 120
    retry {
      count    = 1
      interval = 300
    }
  }
}
```

**4. Mutes that expire.** No manual indefinite mutes. Maintenance silences are scheduled downtimes with an end, scoped as narrowly as possible, created through code or a chat command that requires a duration:

```hcl
resource "datadog_downtime_schedule" "db_maintenance" {
  scope = "service:orders-db AND env:prod"
  monitor_identifier {
    monitor_tags = ["service:orders-db"]
  }
  one_time_schedule {
    start = "2026-12-05T22:00:00Z"
    end   = "2026-12-06T00:00:00Z"      # mandatory by policy; CI rejects a schedule without an end
  }
  message                          = "Planned patching, change CHG-4821"
  mute_first_recovery_notification = true
}
```

(Verify attribute names against the provider version.) When a downtime ends with the monitor still in an alert state, Datadog sends the notification by default, which is the desired behaviour. A daily job lists monitors muted for more than 24 hours or without an end and posts them to the owning team; severity-page monitors muted beyond a limit escalate.

**5. Windows from a detection objective.** Decide "total outage detected within 3 minutes, 10% error ratio within 5 minutes, slow burn within hours" and derive windows: a short window (5 minutes, `sum` of counts) for fast detection, paired with a longer one for slow burns (O35). Replace `avg(last_30m)` of a ratio series with a ratio of summed counts over the window, which weights by traffic and is defined whenever there are any requests.

**6. Monitor the monitoring.** A scheduled report and alerts on: critical monitors in No Data; muted critical monitors; monitors without owner; services without the minimum set. Plus a heartbeat through the whole notification chain: a monitor that is expected to trigger on a schedule (or a paging-tool heartbeat check that alerts when a periodic signal stops), so that a broken integration between monitoring and paging is detected.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Notify on no data | Detects dead services and broken telemetry | False pages for sparse metrics, ephemeral groups, telemetry pipeline delays | Signals with continuous expected data |
| Evaluate missing as zero | Correct for sparse counters; simple | Turns "telemetry broken" into "all good" for error counts | Numerators and event counts, never as the only detector |
| Traffic-floor monitor | Detects total outage and routing failures | Needs seasonal handling; fires on legitimate quiet periods | Any service with expected traffic |
| External synthetic checks | Independent of the service and its telemetry; covers DNS, TLS, edge | Tests one path with synthetic data; cost per run; probe-side false positives | Every critical user journey |
| Short evaluation windows | Fast detection | More sensitivity to blips; needs burn-rate or multi-window logic | Paging on severe conditions |
| Long windows | Stable; catches slow burns | Slow; dilutes short outages | Tickets and slow-burn alerts |
| Enforced expiring downtimes | No forgotten mutes | Friction during long maintenance; must extend explicitly | Always |

### How the fix itself can fail

- **No-data pages flood during a telemetry outage.** If the Agent pipeline or the vendor has an incident, every monitor with no-data notification fires. Group these, route them distinctly, and have an independent check (the synthetic) to distinguish "service down" from "telemetry down".
- **`default_zero` on the denominator** makes the ratio undefined or hides the outage in a different way; fill only numerators, and keep the separate traffic monitor.
- **Traffic floor fires every night or holiday.** Use relative comparisons with seasonality (O33), minimum-volume conditions, or business calendars; otherwise it will be muted, recreating failure 2.
- **Synthetic check hits a shallow health endpoint.** A probe that returns 200 from the edge cache or from a process that cannot reach its database proves little. Probe a real journey with a test account, and assert on content.
- **Downtime scope too broad.** `env:prod` scoped silences everything. Lint scopes in CI; require a service or monitor tag.
- **Alert tests become theatre.** Testing only that a notification can be sent (the "test notification" button) does not test the query. Inject the actual failure condition in a controlled way.

### Follow-ups

**1.** *How should monitors treat missing data?* As a third state with an explicit, per-monitor meaning, never by default. Where data should always exist (request rate at the edge, a heartbeat, queue consumers' commit rate), missing data is itself an alert condition, with a timeframe long enough to ride out reporting delay (Datadog recommends at least twice the evaluation window). Where the metric is sparse by nature (error counts, rare events), missing means zero and should be evaluated as zero. Where groups come and go (pods, hosts in an autoscaling group), missing for one group is normal, so alert on aggregates and let stale groups age out. For ratios, guard the denominator with its own monitor. Write the choice in the monitor's description, and audit monitors in a no-data state as a standing report.

**2.** *How do you detect the absence of expected traffic?* With a positive expectation, measured where the service's failure cannot erase it. Options, best combined: a floor on request count or a comparison with the same period last week, built on counts that evaluate to zero when empty; load-balancer or gateway metrics, which exist even when the service is dead; business-event rates (logins, orders, payments) with thresholds relative to forecast (O32, O33); heartbeat or dead-man's-switch checks for jobs and consumers that should run on a schedule (O37); and synthetic transactions that generate known traffic and verify the result. For low-traffic services, synthetic traffic is also what provides enough signal to evaluate at all.

**3.** *How do you manage mutes and downtimes?* By making expiry mandatory and visibility automatic. Silences are scheduled downtimes with a start, an end, a narrow scope (service or monitor tags, not the environment), a reason and a change reference, created by code or by tooling that refuses a missing end. Manual mutes from the UI are limited by policy to a short maximum. On expiry, a monitor still alerting notifies. A daily report lists active downtimes and anything muted beyond a day, by team; paging-class monitors muted beyond the limit escalate to the team lead. Downtime changes are audit events and are reviewed after incidents. Recurring downtimes (nightly batch windows) are reviewed quarterly, because the batch job they were created for may no longer exist.

**4.** *How do evaluation windows and aggregation hide outages?* A long averaging window dilutes: detection time is roughly window times threshold divided by the size of the excursion, so partial failures take most of the window to register and short outages never do. Averages are taken over points that exist, so missing points remove the outage from the average. `min`-style conditions ("below threshold for the entire window") are defeated by one good or one missing point. Averaging a ratio series gives a quiet minute the same weight as a busy one; a ratio of summed counts does not. Aggregating across hosts or regions with `avg` hides one failing zone behind several healthy ones (the same error as O28). Evaluation delays and requirements for a full window postpone or skip evaluation. Recovery thresholds and auto-resolve settings can close an alert while the problem persists. The remedy is to design from a stated detection-time objective, use multiple windows, and aggregate along the dimension where failures occur.

**5.** *How do you test that alerts work?* By causing the condition and watching the whole chain, on a schedule. In staging and, carefully, in production game days: stop the service or block its traffic and confirm that the traffic-absence monitor, the no-data handling and the synthetic check each fire within their objective and reach the pager with a usable message and runbook link; inject errors or latency at a known rate with a fault-injection tool and check burn-rate alerts; fill a test volume. Keep a permanent end-to-end heartbeat for the notification path. Treat monitors as code with review, validate queries in CI against the API's validation endpoint, and replay historical incidents against new definitions where the data exists. After every real incident, add "which alert should have fired, when did it, and why" to the review (O39), and track detection time (O40) as the measure of whether the monitoring is reliable.

### What a weak answer misses

- It adds "alert on no data" everywhere, without distinguishing continuous signals from sparse ones, and creates a flood.
- It does not see that the service's own telemetry cannot be the only detector of the service's death; no external probe, no edge or business signal.
- It unmutes the monitor but changes nothing about how mutes are created, expire and are reported.
- It cannot do the detection-time arithmetic for an averaged window, or notice that averages ignore missing points.
- It never tests alerts, so the next silent failure is found the same way as this one.

Related: O29 (alert design and noise), O32 (signals that cannot see edge failures), O33 (seasonal traffic thresholds), O35 (multi-window burn rates), O37 (alerting on things that should have happened), O28 (aggregation that hides outliers), O39 (review practice), O40 (time to detect).
