# 06 — Questions: CI/CD, Code Quality & Observability (O01–O40)

**Self-test sheet. No answers here.**
Answers: `06-cicd-quality-observability-answers-part1.md` (O01–O10), `-part2.md` (O11–O20), `-part3.md` (O21–O30), `-part4.md` (O31–O40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** Jenkins pipelines and CI platform (O01–O08), deployment safety (O09–O15), SonarQube and code quality (O16–O21), Datadog distributed tracing and telemetry cost (O22–O27), metrics, dashboards and alerting (O28–O33), SLOs, incidents and observability strategy (O34–O40).

---

## Jenkins pipelines and CI platform

### O01 — The Jenkins controller died and 400 engineers stopped shipping

**Scenario.** One Jenkins controller serves 400 engineers and 2,300 jobs. Its disk filled with build logs and artifacts; the controller crashed and would not restart. The last usable backup of `JENKINS_HOME` was three weeks old. Some jobs had been configured by hand in the UI; a hotfix for a production incident could not be deployed for five hours.

**Ask.** Recover, then redesign the CI platform so the controller is not a single point of failure for production fixes.

**Follow-ups**
1. What state lives on the controller, and what should not?
2. What availability options exist for a Jenkins controller, and what are their limits?
3. How do you make the controller rebuildable from source?
4. How do you split one large controller, and by what boundary?
5. What is the break-glass path for deploying a fix when CI is down?

**Senior answer:** restores from backup, moves builds to agents, adds monitoring and backups.
**Staff answer:** treats the controller as disposable (configuration as code, pipelines in repositories, artifacts and logs externalised), sets zero executors on the controller, partitions by organisation unit, defines recovery objectives and tests restores, and keeps a documented emergency deploy path that does not depend on CI.

### O02 — A 45-minute pipeline

**Scenario.** A service's pipeline takes 45 minutes: 6 min checkout and dependency download, 9 min compile, 22 min tests run serially, 5 min image build, 3 min scan. Developers batch changes to avoid waiting; the merge queue backs up every afternoon; 20% of the time is spent re-downloading the same dependencies on fresh agents.

**Ask.** Bring it under ten minutes and keep it there.

**Follow-ups**
1. Where do you start, and how do you measure?
2. How do you parallelise tests safely?
3. What do you cache on ephemeral agents, and what are the risks of caching?
4. Which checks belong before merge and which after?
5. How do you stop the pipeline from slowing down again?

**Senior answer:** parallelises stages and tests, caches dependencies.
**Staff answer:** profiles stages, splits tests by historical timing, uses remote build and dependency caches with integrity controls, orders stages to fail fast, moves slow suites to post-merge with ownership, and sets a pipeline-duration budget with alerts.

### O03 — Thirty per cent of builds fail and pass on retry

**Scenario.** Main-branch builds fail 30% of the time; re-running usually passes. Engineers have learned to click "retry" without reading the failure. A real concurrency bug was dismissed as a flake for three weeks and reached production. Someone proposes automatic retry of failed tests three times.

**Ask.** Design a flaky-test programme.

**Follow-ups**
1. How do you identify flaky tests objectively?
2. What does quarantine mean, and what are its rules?
3. What does automatic retry hide, and when is it acceptable?
4. What are the common root causes of flakiness?
5. How do you assign ownership and keep the rate down?

**Senior answer:** detects and quarantines flaky tests and fixes the worst.
**Staff answer:** measures flake rate per test from reruns on the same commit, quarantines with an owner and expiry, records retries as a signal rather than hiding them, attacks systemic causes (shared state, time, ordering, test environment), and reports on trend.

### O04 — A shared-library change broke 600 pipelines

**Scenario.** A platform engineer merged a change to the Jenkins shared library that every pipeline loads from the `main` branch. Within minutes 600 pipelines failed with a Groovy error, including a production hotfix deploy. Reverting took 30 minutes because the library's own pipeline used the library.

**Ask.** Design the lifecycle of shared pipeline code.

**Follow-ups**
1. How should consumers reference the library?
2. How do you test pipeline code before release?
3. How do you roll out a library change progressively?
4. How much logic should live in the shared library?
5. How do you get 600 pipelines to adopt new versions?

**Senior answer:** versions the library with tags and tests it.
**Staff answer:** treats it as a product with semantic versions and release channels, unit and integration tests on sample pipelines, canary consumers, a small stable API with logic pushed into versioned tools, and automated upgrade pull requests.

### O05 — Production credentials in a build log

**Scenario.** A pipeline printed environment variables for debugging; the log, readable by 2,000 people, contained a production database password. Separately, a pull request from a fork modified the `Jenkinsfile` to send secrets to an external host, and the build ran it. Agents are long-lived and shared among all teams.

**Ask.** Secure the CI system as the high-value target it is.

**Follow-ups**
1. How do credentials reach a build, and what does masking protect?
2. How should builds of untrusted changes be handled?
3. What do sandboxing and script approval cover?
4. How do you scope what a pipeline can access?
5. How do you move away from stored long-lived secrets?

**Senior answer:** uses credential bindings, restricts fork builds, rotates the secret.
**Staff answer:** rotates and investigates, separates trust levels (no secrets for untrusted builds, pipeline definition from the target branch), uses ephemeral isolated agents, scopes credentials by folder and environment, and replaces stored secrets with short-lived federated identity.

### O06 — Two hundred builds waiting for an agent

**Scenario.** Every Monday morning the queue reaches 200 builds and waits exceed 40 minutes. The 40 static agents are idle at night. A move to Kubernetes-based ephemeral agents cut waiting, but builds became slower (cold caches), image builds need privileged containers, and some builds are killed mid-run when spot nodes disappear.

**Ask.** Design elastic build capacity.

**Follow-ups**
1. How do ephemeral agents work, and what do they cost in start-up time?
2. How do you keep caches warm without sharing state unsafely?
3. How do you build container images without privileged access?
4. Which builds can run on interruptible capacity?
5. How do you set resource requests for builds?

**Senior answer:** uses autoscaled ephemeral agents with a cache volume.
**Staff answer:** sizes agent pods from measured usage, uses remote caches and pre-baked images, rootless image builders, on-demand capacity for long or deploy jobs and spot for retriable ones, with queue-time objectives and cost per build tracked.

### O07 — The controller restarted in the middle of a production deploy

**Scenario.** A deploy pipeline was at step 4 of 7 when the controller restarted for a plugin update. Production was left with half the services on the new version. Re-running the pipeline started from step 1 and re-applied a non-idempotent data fix. Another pipeline had been waiting six hours on a manual approval while holding an agent.

**Ask.** Make deployment pipelines safe to interrupt and resume.

**Follow-ups**
1. What survives a controller restart, and what does not?
2. What makes a deploy step safe to re-run?
3. Where should approval gates sit, and what should they hold?
4. Should CI orchestrate deployments at all? What is the alternative model?
5. How do you prevent two deploys running at once?

**Senior answer:** makes steps idempotent and moves approvals outside the agent.
**Staff answer:** separates build (CI) from deploy (declarative desired state reconciled by a controller), keeps deploy steps idempotent and resumable, uses locks per environment, time-boxed approvals without held executors, and schedules controller maintenance around deployments.

### O08 — One hundred and eighty plugins and a critical advisory

**Scenario.** A security advisory requires upgrading Jenkins core. The controller has 180 plugins, 30 of them unmaintained; the last upgrade broke pipelines for two days. A VP asks whether to "just move to another CI system".

**Ask.** Plan the upgrade and answer the strategic question.

**Follow-ups**
1. How do you upgrade safely?
2. How do you reduce the plugin surface?
3. How do you evaluate a migration to another CI system?
4. What makes pipelines portable?
5. How would you run such a migration?

**Senior answer:** tests the upgrade on a staging controller and removes unused plugins.
**Staff answer:** rebuilds a staging controller from code and replays representative pipelines, audits plugin usage and replaces plugin features with CLI tools in containers, compares platforms on total cost and risk, and migrates incrementally with thin pipelines that call portable scripts.

---

## Deployment safety

### O09 — The canary looked healthy; the full rollout did not

**Scenario.** A canary took 5% of traffic for ten minutes with no alarms and was promoted. At 100%, p99 latency tripled and a downstream database saturated. In retrospect: the canary's error rate was compared against a fixed threshold, its traffic was mostly health checks and one region, and the regression was a per-instance cache that only hurt when all instances were cold.

**Ask.** Explain why the canary missed it and design canary analysis that would not.

**Follow-ups**
1. What should the canary be compared against?
2. Which metrics, and how much traffic and time, give a meaningful verdict?
3. Which problems can a canary not detect?
4. How do you handle load-dependent and capacity regressions?
5. Who decides promotion?

**Senior answer:** compares canary to baseline on more metrics for longer.
**Staff answer:** compares against a concurrent baseline of equal size on service-level and saturation metrics with statistical tests, ensures representative traffic, steps through multiple percentages with bake time, covers downstream metrics, and automates promotion and abort.

### O10 — Blue/green, and no way back

**Scenario.** A blue/green release switched traffic to green. Twenty minutes later a bug was found. Switching back failed: green had applied a schema migration that blue could not work with, and orders written by green used a new enum value. Sessions held in blue's memory had also been lost at the switch.

**Ask.** State what blue/green actually guarantees and make it reversible.

**Follow-ups**
1. What is shared between blue and green?
2. How must schema changes be staged for the switch to be reversible?
3. How do you handle data written by the new version?
4. How do you warm green and move traffic?
5. When is blue/green the wrong strategy?

**Senior answer:** uses backward-compatible migrations and externalises sessions.
**Staff answer:** identifies shared state as the limit of blue/green, uses expand–contract so both versions run on one schema, ensures the old version tolerates new data, shifts traffic gradually with warm-up, and weighs the doubled capacity against canary. See also D40.

### O11 — Nine hundred feature flags

**Scenario.** The codebase has 900 feature flags; 600 have not changed in a year. An engineer reused an old flag name for a new feature and enabled it; dormant code behind the old flag also ran. During another incident the flag service was unreachable, and services fell back to defaults that were wrong for half of them.

**Ask.** Design feature-flag practice for safety, not just speed.

**Follow-ups**
1. What kinds of flags exist, and how do their lifetimes differ?
2. How do you retire flags?
3. What should happen when the flag service is unavailable?
4. How do you test with flags?
5. How are flag changes controlled and audited?

**Senior answer:** cleans up stale flags and sets safe defaults.
**Staff answer:** classifies flags (release, ops, experiment, permission) with owners and expiry, enforces removal, evaluates locally with cached last-known values, tests both states of new flags, and treats flag changes as production changes with review, gradual rollout and audit.

### O12 — The rollback made it worse

**Scenario.** After a bad release, the team rolled back the application. The previous version could not read rows written by the new version and crashed on start. The configuration had been changed separately and was not rolled back. Recovery took three hours.

**Ask.** Define a rollback strategy that works under pressure.

**Follow-ups**
1. What has to be true for rollback to be safe?
2. When is roll-forward the better choice?
3. How do you keep code, configuration and schema versions consistent?
4. How do you test rollback?
5. What is the decision rule during an incident?

**Senior answer:** keeps releases backward compatible and versions configuration with code.
**Staff answer:** requires N−1 compatibility for data and APIs, tests rollback in the pipeline, versions configuration with the artifact, separates deploy from release with flags, and sets a time-boxed rule: mitigate by rollback or flag first, diagnose later.

### O13 — Forty pods ran the same migration

**Scenario.** Schema migrations run at application start-up. A deploy of 40 pods began; one took the migration lock and started a 15-minute index build; the others waited, failed their start-up deadline and were restarted repeatedly. The pod running the migration was itself killed, leaving the lock held and the schema half-changed.

**Ask.** Decide where migrations run in the delivery pipeline and how.

**Follow-ups**
1. What are the risks of migrating at start-up?
2. Where should migrations run instead, and with which credentials?
3. How do you handle long-running migrations?
4. How do you recover from a failed or interrupted migration?
5. How do you sequence migrations with application releases?

**Senior answer:** runs migrations as a separate job before the rollout.
**Staff answer:** separates migration from application start with its own pipeline stage and privileges, keeps migrations short and online, splits long operations out, plans for stuck locks and partial states, and enforces expand–contract ordering.

### O14 — Quarterly releases and a change freeze

**Scenario.** A regulated business releases quarterly after a two-week freeze and a change-approval board. Each release contains about 400 changes, and each has caused a major incident. Leadership's response to incidents has been more approvals and longer freezes. You are asked to improve stability.

**Ask.** Make the case, with evidence and a migration path, for a different delivery model.

**Follow-ups**
1. What is the relationship between batch size and risk?
2. Which delivery metrics would you baseline?
3. How do you satisfy audit and segregation-of-duty requirements with automation?
4. What technical prerequisites are needed?
5. How do you sequence the change in a risk-averse organisation?

**Senior answer:** argues for smaller, more frequent releases with automation.
**Staff answer:** uses delivery-performance evidence, shows that controls can be automated and audited, starts with one service and measurable outcomes, builds prerequisites (tests, trunk-based development, progressive delivery), and brings risk and compliance in as partners.

### O15 — Service A's new version went out before service B's

**Scenario.** A feature needed changes in three services. The release plan said "deploy B, then C, then A". A was deployed first by an automated pipeline; it called an endpoint that did not yet exist and sent a field B rejected. The teams now want a coordinated "release train" for the three services.

**Ask.** Remove the need for ordered deployments.

**Follow-ups**
1. What compatibility rules make services independently deployable?
2. How do you introduce a new endpoint or field safely?
3. How do you verify compatibility before deploy?
4. What role do feature flags play?
5. When is a coordinated release unavoidable?

**Senior answer:** makes changes backward compatible and uses contract tests.
**Staff answer:** applies expand–contract to APIs and events, verifies with consumer-driven contracts against deployed versions, releases behaviour with flags after all parts are present, and tracks the cases where coupling suggests wrong service boundaries.

---

## SonarQube and code quality

### O16 — The quality gate that nobody can pass

**Scenario.** SonarQube was introduced on a ten-year-old codebase with 400,000 existing issues and 22% coverage. The quality gate requires overall coverage of 80% and zero critical issues. Every merge is blocked; teams got an exemption; six months later the gate is disabled everywhere.

**Ask.** Design a gate that is strict and achievable.

**Follow-ups**
1. What is the "new code" approach, and how is new code defined?
2. Which conditions belong in the gate?
3. How do you deal with the existing debt?
4. How do you handle exemptions?
5. How do you roll this out to 200 repositories?

**Senior answer:** applies the gate to new code only.
**Staff answer:** gates on new code with a clear definition per branching model, keeps conditions few and defensible, addresses legacy debt by risk rather than count, makes exemptions visible and expiring, and rolls out with warn-then-block.

### O17 — Eighty per cent coverage, and the bug was in the covered code

**Scenario.** A team meets the 80% coverage gate. An incident review finds the faulty method was "covered" by a test with no assertions. A scan finds 30% of tests assert nothing meaningful, generated code and DTOs inflate the figure, and the hardest module is excluded from analysis.

**Ask.** Explain what coverage measures and build a better signal.

**Follow-ups**
1. What do line and branch coverage tell you, and what do they not?
2. What is mutation testing, and what does it cost?
3. How should exclusions be governed?
4. What happens when a metric becomes a target?
5. Which signals of test quality would you report?

**Senior answer:** adds mutation testing and reviews exclusions.
**Staff answer:** uses coverage as a floor for new code, applies mutation testing selectively to critical modules, reviews exclusions in code review, and tracks outcome measures (escaped defects, change failure rate) alongside.

### O18 — The quality gate adds twenty-five minutes to every pull request

**Scenario.** Analysis of a 3-million-line monorepo takes 25 minutes per pull request, and the pipeline waits for the gate. At peak, 60 analyses queue behind a single background worker on the server. Developers bypass by merging with failing checks.

**Ask.** Make analysis fast enough to stay mandatory.

**Follow-ups**
1. Where is time spent, in the scanner or on the server?
2. How do you reduce the scope of analysis per pull request?
3. Should the pipeline block on the gate?
4. How do you scale the server side?
5. What belongs in the IDE or pre-commit instead?

**Senior answer:** caches analysis and scales the server.
**Staff answer:** measures scanner versus server queue time, analyses per module with incremental caches, runs analysis in parallel with tests and blocks only at merge, scales background processing, and shifts feedback left with IDE linting.

### O19 — Two thousand "vulnerabilities" marked won't-fix

**Scenario.** Static analysis reports 2,000 security findings. Developers have bulk-marked 1,400 as false positive or won't-fix without review. An audit asks for evidence of triage. Among the dismissed items is a genuine SQL injection in an internal admin tool.

**Ask.** Build a triage process that developers respect and auditors accept.

**Follow-ups**
1. What is the difference between a vulnerability and a security hotspot?
2. How do you prioritise findings?
3. Who may dismiss a finding, and with what record?
4. How do you reduce false positives?
5. What do static tools miss?

**Senior answer:** requires review for dismissals and prioritises by severity.
**Staff answer:** ranks by exploitability and exposure, requires justification and a second reviewer for dismissals with sampling audits, tunes rules to cut noise, sets remediation timelines by severity, and complements static analysis with dependency scanning, secrets detection and testing.

### O20 — A critical vulnerability in a library used "somewhere"

**Scenario.** A remote-code-execution vulnerability is announced in a logging library on a Friday. You have 500 services. Nobody can say which services include the library (directly or transitively), which versions are deployed, or which are internet-facing. Patching takes eleven days.

**Ask.** Describe the capability that turns this into a one-day response.

**Follow-ups**
1. How do you know what is in every deployed artifact?
2. How do you prioritise the 500 services?
3. What mitigations are available before patching?
4. How do you make dependency upgrades fast and routine?
5. How do you verify that the fix is deployed?

**Senior answer:** uses dependency scanning and upgrades affected services.
**Staff answer:** maintains bills of materials per artifact linked to deployments, prioritises by exposure, applies temporary mitigations at the edge and by configuration, centralises versions with automated upgrade pull requests and fast pipelines, and verifies from running workloads.

### O21 — Ranking teams by technical-debt days

**Scenario.** A director built a dashboard ranking teams by SonarQube's technical-debt estimate and issue count, and tied it to performance reviews. Within a quarter, debt "fell" 40%: issues were bulk-resolved, files excluded and rules disabled. Administrators also override the gate when releases are late.

**Ask.** Advise the director on measuring and governing code quality.

**Follow-ups**
1. What happened, in terms of measurement theory?
2. Which measures correlate with delivery and reliability outcomes?
3. How should quality data be used with teams?
4. How do you govern rule changes, exclusions and overrides?
5. How do you prioritise real technical debt?

**Senior answer:** stops the ranking and focuses on trends.
**Staff answer:** explains gaming under targets, uses tool metrics as team-owned diagnostics, pairs them with outcome metrics, audits configuration changes and overrides, and prioritises debt by the cost it imposes on frequently changed, high-risk code.

---

## Datadog distributed tracing and telemetry cost

### O22 — Traces that stop at the queue

**Scenario.** In Datadog, a checkout trace shows the HTTP request and a Kafka produce span, then nothing; the consumer's work appears as an unrelated trace. Work submitted to a custom thread pool and one `@Async` method also start new traces. A partner integration sends W3C `traceparent` headers that are ignored.

**Ask.** Explain how trace context propagates and repair each break.

**Follow-ups**
1. What is in a trace context, and how does it cross process boundaries?
2. How does context cross thread boundaries inside a JVM, and where does automatic instrumentation stop?
3. How is context carried through a message broker, and should consumer work be a child or a link?
4. How do you interoperate with other propagation formats?
5. How do you detect broken propagation systematically?

**Senior answer:** propagates headers through Kafka and wraps executors.
**Staff answer:** explains in-process context scoping and carrier injection, chooses parent–child or span links for asynchronous and batch consumption, configures propagation styles for interoperability, and monitors orphan-root rates per service.

### O23 — The failing request was not sampled

**Scenario.** A customer reports intermittent failures on one endpoint, about 1 in 5,000 requests. Traces are sampled at 1% at the start of the request, and no trace exists for any failing request. Raising sampling to 100% would multiply the tracing bill.

**Ask.** Design a sampling strategy that keeps the interesting traces.

**Follow-ups**
1. What are head-based and tail-based sampling, and what does each require?
2. How do Datadog's ingestion controls and retention filters relate?
3. Are metrics derived from traces affected by sampling?
4. How do you guarantee traces for errors and rare paths?
5. How do you capture a specific customer's requests on demand?

**Senior answer:** keeps all error traces and samples the rest.
**Staff answer:** separates ingestion from retention, uses error and rare-trace sampling plus per-service rules, relies on unsampled trace metrics for rates, enables targeted full sampling by attribute for investigations, and budgets ingestion per team.

### O24 — The observability bill tripled

**Scenario.** The Datadog invoice tripled in a quarter. Analysis shows: a new metric tagged with `user_id` and `request_id` created 40 million time series; debug logging was left on in three services; every container emits full access logs that are also indexed; and span ingestion doubled after a framework upgrade.

**Ask.** Bring the cost down without going blind, and stop it recurring.

**Follow-ups**
1. How are custom metrics billed, and what is cardinality?
2. Where do high-cardinality dimensions belong?
3. How do you separate log ingestion, indexing and archiving?
4. How do you attribute cost to teams?
5. What guardrails prevent the next explosion?

**Senior answer:** removes high-cardinality tags and adds log exclusion filters.
**Staff answer:** maps each signal to the cheapest store that answers the question, controls tag cardinality at the client and by metric configuration, indexes logs selectively with archives for the rest, shows cost per team, and adds budgets, alerts on usage metrics and review of new telemetry.

### O25 — Two seconds missing from the trace

**Scenario.** A trace of a slow request shows a 2.3 s server span whose child spans (two SQL queries and one HTTP call) add up to 180 ms. The remaining two seconds are unexplained. It happens to about 1% of requests, mostly at peak.

**Ask.** List what can consume time between spans and how you would find which it is.

**Follow-ups**
1. Which waits are typically not instrumented?
2. How do you distinguish waiting for a connection, a lock, a thread or the CPU?
3. How does a profiler linked to traces help?
4. What custom instrumentation would you add?
5. How do you confirm the fix?

**Senior answer:** suspects pool waits or GC and adds spans around them.
**Staff answer:** enumerates candidates (connection acquisition, executor queueing, lock contention, GC or safepoint pauses, CPU throttling, serialisation), correlates with runtime metrics and continuous profiling, instruments pool-wait time as a first-class metric, and validates with percentiles after the change.

### O26 — Three tools and two hours to connect one request

**Scenario.** During incidents, engineers find a slow trace, then search logs by timestamp and guess, then look at host dashboards for a different service name. Logs are unstructured text; services are named differently in metrics, traces and logs; nobody can tell which version was running.

**Ask.** Design the correlation between signals.

**Follow-ups**
1. Which identifiers must be common across metrics, traces and logs?
2. How do trace identifiers get into logs?
3. What does structured logging change?
4. How do you tie telemetry to deployments?
5. How do you enforce the conventions across 300 services?

**Senior answer:** injects trace IDs into logs and standardises tags.
**Staff answer:** adopts unified service, environment and version tagging everywhere, structured logs with trace and span identifiers, deployment markers and version comparison, and delivers it through a shared starter and CI checks rather than documentation.

### O27 — Vendor agent or OpenTelemetry?

**Scenario.** All services use the vendor's Java agent. Last month an agent upgrade added 8% latency to one service and broke start-up on another. Architecture review proposes moving to OpenTelemetry to avoid lock-in; the observability team worries about losing features and running collectors.

**Ask.** Make a recommendation.

**Follow-ups**
1. What is actually locked in: instrumentation, data format, backend features?
2. What are the options between "all vendor" and "all OpenTelemetry"?
3. What does a collector tier add and cost?
4. How should agent versions be managed?
5. How would you migrate, if at all?

**Senior answer:** compares features and suggests using the OpenTelemetry API for custom instrumentation.
**Staff answer:** separates instrumentation API from export path, standardises custom instrumentation on the open API and semantic conventions while keeping the agent where it adds value, pins and canaries agent versions like any dependency, and defines the conditions for a full move.

---

## Metrics, dashboards and alerting

### O28 — The dashboard says 120 ms; customers say two seconds

**Scenario.** The latency dashboard shows p99 at 120 ms. Customer reports and load-balancer logs show many requests over 2 s. The dashboard query averages the p99 reported by each of 200 hosts; the application computes percentiles in-process over a 10 s window; three overloaded hosts handle most of the slow requests.

**Ask.** Explain why the number is wrong and how to compute percentiles correctly.

**Follow-ups**
1. Why can percentiles not be averaged?
2. What data structure allows correct aggregation across hosts and time?
3. What are the accuracy and cost trade-offs of histograms and sketches?
4. What else hides the slow requests (coordinated omission, measurement point)?
5. What should the dashboard show instead?

**Senior answer:** uses histogram or distribution metrics aggregated centrally.
**Staff answer:** explains non-additivity, uses mergeable sketches or bucketed histograms with suitable bounds, measures at the edge as well as in-process, shows the distribution and per-host outliers, and defines latency indicators as "fraction under threshold".

### O29 — Four hundred pages a week

**Scenario.** The on-call rotation receives 400 pages a week; 85% need no action. Engineers have muted notifications; a real outage was acknowledged and ignored for 25 minutes. Alerts exist for CPU above 80%, every 5xx spike, disk at 70% and each dependency's health check.

**Ask.** Rebuild the alerting.

**Follow-ups**
1. What deserves a page?
2. What is the difference between symptom-based and cause-based alerts?
3. How do you deal with existing alerts?
4. How do you reduce duplicates and cascades?
5. How do you keep it healthy over time?

**Senior answer:** deletes noisy alerts and pages only on user impact.
**Staff answer:** pages on service-level symptoms with burn rates, routes causes to tickets and dashboards, requires an owner and runbook for each alert, groups and suppresses dependents, and reviews alert load as an on-call health metric.

### O30 — An outage with no alert

**Scenario.** A service was down for 40 minutes and no monitor fired. Findings: the error-rate monitor evaluates `errors / requests`, and with zero requests it reported no data, which was configured to be ignored; a second monitor had been muted for a maintenance window three weeks ago and never unmuted; a third averaged over 30 minutes.

**Ask.** Make the monitoring itself reliable.

**Follow-ups**
1. How should monitors treat missing data?
2. How do you detect the absence of expected traffic?
3. How do you manage mutes and downtimes?
4. How do evaluation windows and aggregation hide outages?
5. How do you test that alerts work?

**Senior answer:** alerts on no data and adds a traffic-drop monitor.
**Staff answer:** treats missing data as a signal where traffic is expected, adds external synthetic checks independent of the service's own telemetry, expires mutes automatically, chooses windows from detection-time objectives, and exercises alerts in game days.

### O31 — Instrumenting a new service from nothing

**Scenario.** A new payment-routing service goes live in four weeks. It has an HTTP API, a Kafka consumer, a database and three downstream providers. There is no instrumentation beyond default JVM metrics. You are asked what to measure and what the first dashboard and alerts should be.

**Ask.** Define the instrumentation plan.

**Follow-ups**
1. What do the RED and USE methods cover?
2. Which saturation signals matter for this service?
3. What business metrics belong next to technical ones?
4. How do you choose tags?
5. What are the first alerts?

**Senior answer:** instruments rate, errors, duration and resource use.
**Staff answer:** covers request, consumer and dependency views with consistent tags, includes saturation (pools, queues, lag) and business outcomes per provider, keeps cardinality bounded, and derives alerts from objectives rather than from every metric.

### O32 — Everything is green and users cannot log in

**Scenario.** Server dashboards are healthy: error rate 0.1%, latency normal. Support is flooded: users cannot log in from mobile. The cause is an expired certificate on a CDN path for one API hostname; the requests never reach the services, so nothing is recorded.

**Ask.** Explain the blind spot and close it.

**Follow-ups**
1. Where is each of your signals measured, and what can it not see?
2. What do synthetic tests and real-user monitoring add?
3. How do you monitor third-party and edge components?
4. How do you detect a drop in successful business events?
5. How do you decide which user journeys to probe?

**Senior answer:** adds synthetic checks and real-user monitoring.
**Staff answer:** maps measurement points along the request path, measures from the client side and from outside, monitors expected-volume business metrics for drops, and probes critical journeys end to end from several regions and networks.

### O33 — Static thresholds on a weekly cycle

**Scenario.** Traffic varies fivefold between night and day and by weekday. A fixed threshold on request rate and latency either fires every Monday morning or misses a 40% drop on a Sunday. After each deploy several alerts fire and resolve by themselves.

**Ask.** Choose detection methods for seasonal signals and for change events.

**Follow-ups**
1. What do anomaly and forecast monitors do, and where do they fail?
2. When is a simple ratio or comparison to last week better?
3. How do you combine signals to reduce false positives?
4. How do you account for deploys?
5. How do you evaluate an alert's quality?

**Senior answer:** uses anomaly detection for seasonal metrics.
**Staff answer:** prefers ratios and objectives that are naturally seasonal-invariant, uses anomaly detection for volume with care about training periods, composes conditions, annotates and correlates with change events, and tracks precision and recall of alerts.

---

## SLOs, incidents and observability strategy

### O34 — Define SLOs for checkout

**Scenario.** Leadership wants "five nines" for checkout. Today there is no SLO; availability is reported as server uptime. Checkout depends on a payment provider with a 99.9% commitment, an inventory service and a database. Typical traffic is 300 req/s; at night it is 5 req/s.

**Ask.** Define the indicators, targets and windows, and respond to "five nines".

**Follow-ups**
1. What makes a good indicator, and where is it measured?
2. How do you choose the target?
3. How do dependencies bound what is achievable?
4. How do low-traffic periods affect a request-based objective?
5. Who owns the objective, and how is it reviewed?

**Senior answer:** defines availability and latency indicators with a 99.9% target.
**Staff answer:** defines indicators from the user's view (valid requests, success, latency threshold), sets targets from user need and cost with dependency arithmetic, handles low traffic, and establishes ownership, review cadence and consequences.

### O35 — The alert fires on blips and misses slow burns

**Scenario.** An alert pages when the error rate exceeds 1% for five minutes. It fires on every brief spike that consumes almost no error budget, and it missed a 0.3% error rate that lasted three days and consumed the whole month's budget for a 99.9% objective.

**Ask.** Design alerting from the error budget.

**Follow-ups**
1. What is a burn rate?
2. Compute the burn rate that exhausts a 30-day budget in two days.
3. Why use multiple windows and multiple burn rates?
4. What are the detection time and reset time of your alerts?
5. How do you handle low-traffic services?

**Senior answer:** alerts on burn rate instead of raw error rate.
**Staff answer:** derives multi-window, multi-burn-rate alerts (fast burn pages, slow burn tickets) with the arithmetic, explains precision and recall trade-offs, and adapts for low volume.

### O36 — The error budget is spent, and the launch is on Thursday

**Scenario.** With ten days left in the window, checkout has consumed 130% of its error budget, mostly from one incident caused by a cloud provider. Product wants to launch a major feature on Thursday. Engineering wants a freeze. There is no written policy.

**Ask.** Decide, and write the policy that should have existed.

**Follow-ups**
1. What is an error budget policy, and who agrees to it?
2. Should the provider-caused incident count?
3. What are the options between "freeze" and "ship anyway"?
4. How do you make the launch safer if it goes ahead?
5. What happens when budgets are repeatedly exhausted?

**Senior answer:** freezes risky changes until the budget recovers.
**Staff answer:** separates the decision from the missing policy, counts all user-visible unreliability while directing the response to its cause, offers risk-reduced launch options with explicit sign-off, and writes a policy with thresholds, actions and escalation.

### O37 — An SLO for something with no requests

**Scenario.** A nightly settlement pipeline and a streaming enrichment job have no request/response. Last month the settlement finished nine hours late twice, and the stream ran for two days producing records with a null field. Neither triggered an alert because "the jobs were green".

**Ask.** Define indicators and objectives for data pipelines.

**Follow-ups**
1. Which dimensions of quality apply to pipelines?
2. How do you measure freshness and completeness?
3. How do you detect incorrect data?
4. How do you alert on something that should have happened and did not?
5. How do these objectives relate to downstream consumers' objectives?

**Senior answer:** defines freshness and success-rate objectives.
**Staff answer:** defines freshness, completeness, correctness and throughput indicators measured at the output, uses watermarks, reconciliation counts and data-quality checks, alerts on deadlines and absence, and agrees objectives with consumers.

### O38 — Forty people on the call and nobody in charge

**Scenario.** A severity-1 outage lasted three hours. Forty engineers joined; three made conflicting production changes; executives asked for updates in the same channel; nobody tracked what had been tried. The fix, a rollback, was available after 20 minutes but was debated for an hour.

**Ask.** Describe how the incident should have been run.

**Follow-ups**
1. Which roles are needed, and what does each do?
2. How are changes during an incident controlled?
3. Mitigation versus diagnosis: what is the rule?
4. How is communication handled?
5. How do you train people for this?

**Senior answer:** assigns an incident commander and prioritises rollback.
**Staff answer:** uses an incident command structure with clear roles and a single decision-maker, a mitigation-first rule with time-boxes, a change log, separate stakeholder communication, and regular drills and reviews of incident handling itself.

### O39 — "Root cause: human error"

**Scenario.** A postmortem concludes that an engineer ran a command against production instead of staging; the action item is "be more careful" plus retraining. It is the third similar incident this year. Of 120 postmortem action items, 85 are open.

**Ask.** Fix the postmortem practice.

**Follow-ups**
1. Why is "human error" not a root cause?
2. What does a blameless review look for?
3. What makes an action item effective?
4. How do you make sure actions are completed?
5. How do you learn across incidents?

**Senior answer:** makes postmortems blameless and adds guardrails.
**Staff answer:** analyses the conditions that made the error likely and its impact large, favours systemic controls over vigilance, limits and prioritises actions with owners and dates, tracks completion at leadership level, and analyses incident themes periodically.

### O40 — Your first ninety days: observability for 300 services

**Scenario.** You join as a Staff engineer. There are 300 services, three logging formats, dashboards nobody trusts, 12% of services with an SLO, an observability bill growing 60% a year and a mean time to detect of 35 minutes. You have two engineers and no mandate.

**Ask.** Present your plan.

**Follow-ups**
1. What do you assess first, and how?
2. What do you standardise, and what do you leave to teams?
3. How do you get adoption without a mandate?
4. How do you show progress?
5. What do you deliberately not do?

**Senior answer:** standardises libraries and dashboards and rolls out SLOs.
**Staff answer:** starts from the outcomes that matter (detection and recovery time, cost), builds a paved path that makes the right thing the default, proves it on critical services, publishes scorecards, ties cost to owners, and sequences work so each step funds the next.
