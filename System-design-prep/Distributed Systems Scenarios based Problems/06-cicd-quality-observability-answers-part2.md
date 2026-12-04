# 06 — Answers, Part 2: CI/CD, Code Quality & Observability (O11–O20)

Staff-level reference answers for `06-cicd-quality-observability-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## O11 — Nine hundred feature flags

### The 60-second answer

A feature flag is a production configuration change that bypasses the deployment pipeline, and each one adds a code path that somebody has to keep correct. Nine hundred flags with 600 untouched for a year means the organisation creates flags but never retires them, so the codebase carries hundreds of dormant branches that can be woken by a name collision, which is what happened here and is the mechanism documented in the Knight Capital order. I would do four things. First, classify every flag (release, experiment, ops, permission) with an owner and, for the short-lived kinds, an expiry that the build enforces. Second, make flag names write-once: a retired name is tombstoned and can never be created again. Third, make evaluation independent of the flag service: the SDK evaluates locally from a cached rule set, the cache survives restarts, and the coded default of every flag is the value production actually serves, not the value it had on the day the flag was created. Fourth, treat a flag change as a production change: reviewed, rolled out by percentage, audited and visible on the same timeline as deployments. The work is unglamorous; the first deliverable is deleting about 600 flags.

### Mechanism from first principles

A flag has three parts, and each failed in the scenario.

**1. A branch in code.** `if (flags.isEnabled("x")) newPath(); else oldPath();` Both paths are shipped. The path that is not being served is not exercised by production traffic and usually not by tests, but it compiles, deploys and waits. With 600 stale flags and, say, three call sites each, there are about 1,800 conditionals whose untaken side nobody has run for a year. Its dependencies (tables, downstream APIs, message formats) have moved on. That code is not "off"; it is unverified.

**2. A name.** The flag key is a global identifier shared by every version of every service that ever read it, and by the flag service's stored rules. Nothing scopes it in time. Reusing a key creates an alias: the new feature and the old dormant branch are now controlled by one switch. The engineer enabled "their" flag and also executed code from a year ago.

This is the Knight Capital failure (1 August 2012) as the SEC order describes it. New order-routing code repurposed a flag that had previously activated an old function ("Power Peg") that had not been used for years but was still present on the servers. The new code was deployed to seven of eight servers; the eighth was missed and there was no second person reviewing the deployment. When the flag was turned on, the eighth server ran the old code, which sent orders without tracking fills against the parent order. In about 45 minutes it produced millions of executions and a loss reported at the time as about $440 million (the SEC order states the loss as more than $460 million). Two independent defects had to line up: dead code left in place, and a reused flag. Either cleanup would have prevented it.

**3. A value with a supply chain.**

```
 flag service (rules, targeting, audit log)
        |  streaming or polling
        v
 SDK in-process cache  <----  bootstrap: local file / relay proxy / persistent store
        |  local evaluation (no network call per evaluation)
        v
 isEnabled("x", context, DEFAULT)   <-- coded default, one per call site
```

SDKs for LaunchDarkly, Unleash and OpenFeature-compatible providers evaluate locally against a rule set held in memory. If the service becomes unreachable, a running process keeps using the last rule set it received, so a flag-service outage does not affect it. The exposed processes are the ones that start during the outage: they have no cache, so every evaluation returns the default written at the call site.

Now the arithmetic of "wrong for half of them". A release flag is created with default `false` (feature off). The feature is rolled out to 100% and left there. From then on the truth in production is `true`, but the coded default is still `false`. Any pod that starts while the flag service is down silently reverts that feature. With 600 stale flags, many of them at 100%, a cold start during a flag-service outage does not run "safe defaults"; it runs a version of the product that has not existed for a year: old code paths against the current schema and current downstream contracts. And pods do start during incidents, because autoscaling, crash loops and operators restarting things are what incidents consist of. The system was therefore in a mixed state: old pods with correct cached values, new pods with year-old behaviour.

A second, smaller effect: the default is duplicated per call site. The same flag read in three places with defaults `false`, `false`, `true` gives an inconsistent feature under fallback.

### Diagnosis

Establish the inventory first, then the two specific failures.

1. **Flag inventory from the flag service.** Export key, creation date, last modification, current rule (serving one variation to 100%?), and last evaluation time if the product records it. The scenario's figure (600 unchanged in a year) comes from here. Split by serving state: "100% on for > 90 days" are removal candidates where the old branch is deleted; "100% off for > 90 days" are abandoned experiments where the new branch is deleted.

2. **Code references.** For each key, find call sites across repositories. LaunchDarkly publishes a code-references scanner (`ld-find-code-refs`); otherwise a search is enough if keys are constants:

```bash
# keys defined in the flag service but with no reference in any repository
comm -23 <(sort flags-in-service.txt) \
         <(grep -rhoE 'Flags\.[A-Z0-9_]+' --include='*.java' repos/ | sort -u | ./constant-to-key.sh)
```

Keys with zero references are deleted from the service immediately; they are also the names most likely to be reused by accident.

3. **The reuse incident.** `git log -S'"checkout-v2"' --all --oneline` across repositories shows every commit that added or removed the string. Two unrelated introductions separated by a year is the proof. The flag service's audit log shows who enabled it and when; put that next to the error timeline.

4. **The fallback incident.** Evaluation telemetry by reason. OpenFeature's evaluation details carry a reason (`DEFAULT`, `TARGETING_MATCH`, `STATIC`, `CACHED`, `ERROR` and others) and an error code (for example `PROVIDER_NOT_READY`, `FLAG_NOT_FOUND`). If you emit a counter tagged with flag and reason, the incident looks like a step in `reason=ERROR` on exactly the pods whose start time falls inside the outage:

```
flag_evaluation_total{flag="pricing-engine-v3", reason="ERROR", error="PROVIDER_NOT_READY"}   0 -> 4,200/min
pod start time 14:07, flag service outage 13:55-14:40
```

   If you have no such metric, compare behaviour by pod age during the outage; that absence is itself a finding.

5. **Default drift.** For every flag, compare the coded default with what the service currently serves to the majority of traffic. Every mismatch is a latent incident. This is a script over the export from step 1 and the constants from step 2.

### Fix

**Immediate (this week).**

- Forbid key reuse in the flag service: archive rather than delete keys so that creation of an existing key fails, and add the registry check below to CI.
- Correct coded defaults for every flag that has served one value to 100% for more than 30 days. This is a mechanical pull request per service.
- Give SDKs a bootstrap source so a cold start does not depend on the flag service (file written at deploy time, relay proxy, or persistent store; details in follow-up 3).

**Durable design.** One registry file per service, in the repository, reviewed like code. The flag service holds the rules; the registry holds the obligations.

```yaml
# flags.yaml -- every flag read by this service must be declared here
flags:
  - key: checkout.new-tax-engine
    type: release            # release | experiment | ops | permission
    owner: team-checkout
    created: 2026-10-02
    expires: 2026-12-15      # mandatory for release and experiment
    default: false           # must equal the value production serves once rollout is complete
    removal-ticket: CHK-4411
  - key: checkout.disable-recommendations
    type: ops                # kill switch: long-lived, no expiry, reviewed every 6 months
    owner: team-checkout
    default: false           # false = recommendations ON; the safe state under fallback
    runbook: https://runbooks.example/checkout/shed-recommendations
retired:                     # tombstones: these keys may never be declared again
  - checkout-v2
  - new-cart
```

A build step fails when a flag is past expiry, undeclared, or reuses a tombstone:

```groovy
stage('Flag hygiene') {
  steps {
    sh '''
      set -euo pipefail
      today=$(date +%F)
      # 1. expired release/experiment flags fail the build
      yq -r '.flags[] | select(.type=="release" or .type=="experiment")
             | select(.expires < "'"$today"'") | .key' flags.yaml > expired.txt
      # 2. keys used in code but not declared
      grep -rhoE 'FlagKey\\.of\\("[^"]+"\\)' src/main/java | sed -E 's/.*"([^"]+)".*/\\1/' | sort -u > used.txt
      yq -r '.flags[].key' flags.yaml | sort -u > declared.txt
      comm -23 used.txt declared.txt > undeclared.txt
      # 3. tombstoned keys must not reappear
      yq -r '.retired[]' flags.yaml | sort -u > retired.txt
      comm -12 declared.txt retired.txt > reused.txt
      for f in expired undeclared reused; do
        if [ -s "$f.txt" ]; then echo "flag check failed: $f"; cat "$f.txt"; exit 1; fi
      done
    '''
  }
}
```

A single wrapper owns defaults and telemetry, so a default exists in one place per flag rather than at each call site. Using the OpenFeature Java SDK (the vendor-neutral API from the Cloud Native Computing Foundation, CNCF):

```java
public final class Flags {
    private final Client client = OpenFeatureAPI.getInstance().getClient();
    private final MeterRegistry meters;
    private final Map<String, Boolean> defaults;   // loaded from flags.yaml at build time

    public Flags(MeterRegistry meters, Map<String, Boolean> defaults) {
        this.meters = meters;
        this.defaults = defaults;
    }

    public boolean isEnabled(String key, EvaluationContext ctx) {
        Boolean def = defaults.get(key);
        if (def == null) {
            throw new IllegalArgumentException("Undeclared flag: " + key);   // fails in tests, not in production
        }
        FlagEvaluationDetails<Boolean> d = client.getBooleanDetails(key, def, ctx);
        meters.counter("flag.evaluation", "flag", key,
                       "reason", String.valueOf(d.getReason()),
                       "value", String.valueOf(d.getValue())).increment();
        return d.getValue();
    }
}
```

The `value` and `reason` tags are low-cardinality (a handful of values each). Do not tag with user or request identifiers (see O24).

Removal is part of the definition of done: the pull request that introduces a release flag also opens the removal ticket, and the removal pull request deletes the losing branch, the constant, the registry entry (moving the key to `retired`) and finally the flag in the service.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Expiry enforced by failing the build | Flags get removed; debt cannot accumulate silently | Builds fail for a non-functional reason; teams extend dates unless extensions are visible | Release and experiment flags. Start as a warning for 30 days |
| Expiry as dashboard and nagging only | No friction | The current state: 600 stale flags | Never as the only control |
| Bootstrap from a file baked at deploy | Cold start independent of flag service; deterministic | Values as of deploy time, possibly stale by days | Default for all services |
| Relay proxy or persistent store close to the workload | Fresh values during a flag-service outage | Another component to run and monitor; must itself be available | Large fleets, strict startup requirements |
| Fail start-up when no flag data is available | No process runs with wrong defaults | Flag service becomes a hard dependency for scaling out during incidents | Rarely; only where a wrong default is worse than no capacity (for example a compliance block) |
| Flags as static configuration in the repository (no service) | Reviewed and versioned with code; no runtime dependency | Change needs a deploy; no percentage rollout or targeting | Small systems; long-lived permission toggles with few changes |
| Central flag service with local evaluation | Instant change, targeting, gradual rollout, audit | A powerful change path that bypasses the pipeline | Any organisation at this scale, with the controls in follow-up 5 |

### How the fix itself can fail

- **Mass cleanup removes a live path.** Deleting 600 flags means deleting 600 branches. A flag that looks stale may be an ops kill switch that is used once a year. Guardrail: classify before deleting; delete in small pull requests per flag with the evaluation metric showing 100% one way for 30 days; deploy through the normal canary.
- **Expiry dates are extended forever.** Guardrail: an extension needs a reason in the registry, and a report lists flags extended more than twice. Cap the number of active release flags per service (for example ten) so a new flag requires removing an old one.
- **The bootstrap file is stale and worse than the default.** A file from a deploy three weeks ago may predate a kill switch that was thrown yesterday. Guardrail: bootstrap order is live service, then relay or persistent store, then file, then coded default; alert on any pod that has run on bootstrap data for more than a few minutes.
- **The wrapper throws on an undeclared flag in production.** Guardrail: the declared-versus-used check runs in CI, and in production the wrapper logs and returns `false` rather than throwing (configuration switch by environment).
- **Tombstones are per-repository but keys are global.** Two services can still collide. Guardrail: enforce a key prefix per service or team (`checkout.*`), and rely on the flag service refusing to recreate an archived key.

### Follow-ups

**1.** Pete Hodgson's taxonomy (on martinfowler.com) distinguishes four kinds by how long they live and how dynamically they change. *Release toggles* hide unfinished or unproven code so it can be merged and deployed dark; they are the same for all users at a point in time, change a few times during rollout, and should live days to a few weeks. *Experiment toggles* route cohorts of users to variants for A/B testing; they are evaluated per request with stable assignment, and live as long as the experiment needs for statistical significance, typically weeks. *Ops toggles* let operators degrade or disable behaviour (kill switches, load shedding); most are short-lived around a risky release, but a small number are deliberately permanent and must change in seconds. *Permission toggles* expose features to subsets of users (plans, beta groups, internal staff); they are per-request and can live for years. The practical consequence is that one policy does not fit: release and experiment flags get mandatory expiry; ops flags get a runbook and a periodic exercise; permission flags are really entitlements and often belong in the entitlement system rather than the flag system, because product, billing and support depend on them.

**2.** Retirement is a workflow with an owner, not a cleanup day. At creation: owner, type, expiry and a removal ticket. At 100% rollout: start a soak period (for example two weeks), then the removal pull request deletes the conditional and the losing branch, the tests for the losing branch, and the constant. After that pull request is deployed everywhere and the evaluation metric for the key is zero, archive the flag in the service and move the key to the tombstone list. The order matters: removing the flag from the service while code still evaluates it sends that code to its coded default. Enforcement: the build check above, a cap on active release flags per service, and a monthly report of flags by age and owner. For the existing 600, triage by serving state and references (no references: archive now; 100% on: remove old branch; 100% off: remove new branch and ask whether the feature is dead), and budget it as real work, because each removal is a code change that needs review and a canary.

**3.** Running processes should not notice: they evaluate locally from the last rule set received, and the SDK reconnects in the background. Starting processes need a source other than the service, in this order of preference: a relay or proxy in the same cluster (LaunchDarkly Relay Proxy, Unleash Edge or proxy), a persistent store or backup file that the SDK reads at start (Unleash's Java SDK keeps a local backup file; LaunchDarkly server SDKs can read from a persistent feature store), a bootstrap file produced at deploy time, and last the coded default. The coded default must be the value that production serves when rollout is complete, and for ops flags the conservative state. Do not make flag evaluation a blocking remote call, and do not block start-up indefinitely waiting for the flag service: use a bounded initialisation timeout (a few seconds), then proceed on bootstrap data and emit a metric. Finally, test it: block the flag service's address in a staging environment, restart a service, and compare behaviour. The scenario's failure is one that a 30-minute game day would have found.

**4.** Testing every combination is impossible (ten independent flags already give 1,024 combinations), so narrow the problem. For a new flag, test both states of the code it guards, at unit and component level, by injecting an in-memory flag provider; do not call the real service from tests. Run the main integration suite in two configurations: the current production configuration (exported from the flag service, so tests reflect reality), and that configuration with the flags about to be released turned on. Add a third run for the fallback configuration (all coded defaults) on critical services, since that is the state a cold start in an outage produces. Avoid combinations by design: keep flags independent, do not nest them, and where two flags interact write an explicit test for that pair. For data-affecting flags, test the transition both ways (on, then off) because the off path must read data written by the on path; that is the rollback requirement of O12 applied to a flag.

**5.** A flag change alters production behaviour without a deployment, so it needs the controls a deployment has, scaled to risk. Access: role-based permissions per project and environment; production changes to release and ops flags restricted to the owning team; a second approver for flags marked high-impact (most flag services support approval workflows; verify for your product and plan). Rollout: percentage or ring-based exposure with the same health checks as a canary (O09), not 0% to 100% in one step. Audit: an immutable log of who changed which flag, from what to what, when and why, exported to the log platform and retained according to the audit requirement; many organisations keep flag rules in a repository and apply them through the API so that change history is a Git history. Visibility: every flag change emits an event to the observability platform so it appears on dashboards alongside deploy markers, and the incident checklist asks "which flags changed in the last hour?" as well as "what was deployed?". Emergency use of an ops flag does not need pre-approval, but it does need the record afterwards.

### What a weak answer misses

- The flag-service outage hurts processes that start during the outage, not running ones, and the damage is caused by coded defaults that were never updated after rollout.
- Reusing a flag name aliases new code with dormant code; retired names need tombstones, and dead branches must be deleted rather than left behind a flag that is "off".
- Flag types have different lifetimes; a single expiry rule either blocks legitimate kill switches or lets release flags live for ever.
- A flag flip is a production change with no pipeline; without review, gradual rollout, audit and change events it is the least controlled change path in the company.
- Cleanup is itself risky code change, 600 times over; it needs evidence per flag and normal progressive delivery.

Related: O09 (canary analysis applies to percentage rollouts), O12 (flags separate deploy from release; turning a flag off is a rollback and needs the same compatibility), O15 (flags to release cross-service features without ordering), O24 (cardinality of evaluation metrics), O38 (change control during incidents).

---

## O12 — The rollback made it worse

### The 60-second answer

Rollback restores the binary. It does not restore the rows, messages, cache entries or configuration that the new version produced, so a rollback is safe only if the previous version can run against the world the new version left behind. That property is N−1 compatibility, and it has to be designed in and tested, because in the scenario it was assumed. My strategy has five parts. Every release must be able to coexist with, and be replaced by, the previous one: schema changes use expand–contract, and a new enum value or field is released in two steps, readers first and writers second. Configuration is versioned and shipped with the artifact so that one identifier names code plus configuration and one command reverts both. Deploy is separated from release with flags, so the first mitigation for most regressions is turning a flag off, which takes seconds. The pipeline proves rollback on every release by deploying N, writing data, rolling back to N−1 and running N−1's tests. And during an incident there is a pre-agreed rule: if the fault correlates with a change, revert the change within a fixed time-box, and diagnose afterwards. Releases that cannot be rolled back are allowed but must be declared, with a rehearsed roll-forward plan.

### Mechanism from first principles

The state of a running service is a tuple, not a version number:

```
 state = ( code, configuration, schema, data at rest, messages in flight, cache contents, client state )
```

A deploy of version N changes `code` and, over the following minutes, everything to its right: N writes rows, publishes events, populates caches and hands tokens or payloads to clients. A rollback changes `code` back to N−1 and nothing else. N−1 now meets inputs that did not exist when it was tested.

```
            t0 deploy N         t1 fault noticed      t2 rollback to N-1
 code        N-1 ----> N ------------------------------> N-1
 config      c1 --(changed separately at t0-2h)--> c2 ---------------- c2   (not reverted)
 schema      s1 ----> s2 --------------------------------------------- s2   (not reverted)
 data        d(N-1) ... + rows written by N (new enum value, new JSON field, new format)
 topics      events v1 ... + events v2 still in the log, retained 7 days
 cache       entries serialised by N, TTL 24 h
```

Each mismatch has a concrete failure:

- **Unknown enum value.** N wrote `status = 'PARTIALLY_SHIPPED'`. N−1 maps the column with `Enum.valueOf` (JPA `@Enumerated(EnumType.STRING)` does this) and throws `IllegalArgumentException: No enum constant ...OrderStatus.PARTIALLY_SHIPPED`. If the row is read on a start-up path (a cache warm-up, a scheduled job that scans open orders, a Kafka consumer resuming from its committed offset), every instance of N−1 crashes at start. That is the scenario's "crashed on start".
- **Unknown field or changed shape** in a JSON column, cache entry or event. A strict deserialiser rejects it; a lenient one ignores it and may then write the record back without the field, destroying N's data.
- **Schema.** N's migration dropped or renamed a column N−1 selects, or added a `NOT NULL` column without default that N−1's inserts do not supply.
- **Configuration.** N−1 running with configuration written for N: a property N−1 does not know is ignored; a changed value (a URL, a pool size, a topic name) applies to code that was never tested with it. Because the configuration was changed through a separate path, nobody had a single "previous state" to return to.
- **Messages and offsets.** A consumer of N−1 restarted at the committed offset re-reads events produced by N. If it cannot parse them it either crashes in a loop or, with a dead-letter policy, discards business events.

The arithmetic of the three hours matters for the decision rule. Suppose detection took 10 minutes and the rollback itself 10. The rollback failed at about minute 20. From there the team was diagnosing a crashing old version, a configuration mismatch and the original bug at once, with a growing volume of new-format rows: at 50 writes per second, each additional hour adds 180,000 rows that the old version cannot read. The cost of an incompatible rollback grows with time, so the compatibility decision has to be made before the release, not during the incident.

Compatibility is needed in both directions, and the two directions have different names:

| Direction | Requirement | Needed for |
|---|---|---|
| Backward: new code reads old data | N reads what N−1 wrote | Deploying at all |
| Forward: old code reads new data | N−1 reads what N wrote | Rollback, and rolling deploys where N−1 and N run side by side |

Teams test the first because the deploy fails without it. The second is only exercised by a rolling deploy (briefly) and by a rollback (when it is too late).

### Diagnosis

During the incident, in this order:

1. **What changed, across all change paths.** `kubectl rollout history deployment/orders`, `helm history orders -n prod` (revision, chart version, app version, status), the configuration repository's log, the flag audit log, and the migration history (`flyway info`, or `SELECT version, description, installed_on, success FROM flyway_schema_history ORDER BY installed_rank DESC LIMIT 5`). In the scenario this step would have shown three independent changes with three different timestamps.

2. **Why the old version will not start.** Read the first exception, not the last:

```
kubectl logs deploy/orders -n prod --previous | grep -m1 -B2 -A12 'Caused by'

Caused by: java.lang.IllegalArgumentException:
  No enum constant com.example.orders.OrderStatus.PARTIALLY_SHIPPED
    at java.base/java.lang.Enum.valueOf(Enum.java:...)
    at org.hibernate.type...          <- mapping a row, not parsing a request
    at com.example.orders.OpenOrderCache.warmUp(OpenOrderCache.java:41)   <- start-up path
```

3. **How much new-format data exists.** This decides between patching the reader and converting the data:

```sql
SELECT status, count(*), min(created_at), max(created_at)
FROM orders
WHERE created_at > timestamp '2026-11-30 13:00'
GROUP BY status;
```

4. **Configuration drift.** Diff the configuration the running pods actually have against the version that N−1 was last run with: `kubectl get configmap orders-config -o yaml` versus the manifest at the previous release tag. If the configuration is not in version control, that is the finding.

5. **Other persisted outputs of N.** Topics (`kafka-console-consumer` on the last few hundred records and check the schema version), caches (key prefix or serialisation version), scheduled jobs' state tables.

Before any release, the same questions are asked in review: what does this version write that the previous version has never seen?

### Fix

**Immediate mitigation in the scenario.** Once rollback has failed, stop oscillating. Choose one of two exits and commit to it. (a) Roll forward: redeploy N (which starts and can read its own data) with the faulty behaviour disabled by flag or a one-line fix; this is usually fastest when the fault is in a new feature. (b) Make N−1 tolerant: ship N−1 plus a reader patch (unknown enum mapped to a safe value, unknown fields ignored) as N−1.1. Do not hand-edit production rows under pressure unless the count is small and the mapping is unambiguous; if you do, script it, review it, and run it in a transaction. In both cases restore the configuration to the version matching the code you are running.

**Durable fix 1: two-step releases for anything persisted.** A new enum value, field, event type or format is introduced by a release that can read it, and only a later release writes it. The writer release can then be rolled back to a version that reads everything.

```
 release N   : reader understands PARTIALLY_SHIPPED; nothing writes it          (rollback target for N+1)
 release N+1 : writer emits PARTIALLY_SHIPPED behind flag orders.partial-ship
 flag on     : gradually; flag off is the first rollback
 release N+2 : flag and old path removed (now N+1 must still read it: it does)
```

**Durable fix 2: tolerant readers.** Old code should degrade, not crash, on input from the future.

```java
public enum OrderStatus {
    CREATED, PAID, SHIPPED, DELIVERED, CANCELLED,
    @JsonEnumDefaultValue UNKNOWN;       // anything this version does not know

    public static OrderStatus fromDb(String s) {
        try { return valueOf(s); }
        catch (IllegalArgumentException e) { return UNKNOWN; }
    }
}

@Converter(autoApply = true)
class OrderStatusConverter implements AttributeConverter<OrderStatus, String> {
    public String convertToDatabaseColumn(OrderStatus s) {
        if (s == OrderStatus.UNKNOWN)   // never overwrite a value we did not understand
            throw new IllegalStateException("refusing to persist UNKNOWN status");
        return s.name();
    }
    public OrderStatus convertToEntityAttribute(String s) { return OrderStatus.fromDb(s); }
}
```

```java
ObjectMapper mapper = JsonMapper.builder()
    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
    .configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE, true)
    .build();
```

The tolerant reader must also not destroy what it does not understand: code that loads an entity, sees `UNKNOWN`, and saves it back must leave the column alone (the converter above refuses; alternatively mark the column `updatable = false` on paths that do not own it, or use partial updates). Business logic must decide what to do with `UNKNOWN` (usually skip and count, never treat as a terminal state).

**Durable fix 3: configuration travels with the artifact.** One chart version pins the image by digest and carries the configuration; a checksum annotation restarts pods when configuration changes; `helm rollback` (or a Git revert under GitOps) reverts both.

```yaml
# templates/deployment.yaml
spec:
  template:
    metadata:
      annotations:
        checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
    spec:
      containers:
        - name: orders
          image: "registry.example/orders@{{ .Values.image.digest }}"
          envFrom:
            - configMapRef: { name: {{ include "orders.fullname" . }}-config }
```

```bash
helm history orders -n prod
helm rollback orders 41 -n prod --wait --timeout 5m     # code + config of revision 41
```

Secrets are referenced by version, not copied; dynamic values that must change without a release (flags, limits) live in the flag system with their own audit trail (O11).

**Durable fix 4: test rollback in the pipeline.**

```groovy
stage('Rollback rehearsal') {
  steps {
    sh '''
      set -euo pipefail
      ns=rb-$BUILD_NUMBER
      helm install orders ./chart -n $ns --create-namespace --version "$PREV_CHART" --wait   # N-1
      ./run-migrations.sh "$NEW_VERSION" $ns                                               # expand only
      helm upgrade orders ./chart -n $ns --version "$NEW_CHART" --wait                       # N
      ./load.sh $ns --duration 120s --all-flags-on          # N writes rows, events, cache entries
      helm rollback orders 1 -n $ns --wait                  # back to N-1, schema stays at N
      ./smoke.sh $ns --suite "$PREV_VERSION"                # N-1's own tests against N's data
      kubectl -n $ns logs deploy/orders | (! grep -E 'No enum constant|UnrecognizedProperty|SQLSyntaxError')
    '''
  }
  post { always { sh 'kubectl delete ns rb-$BUILD_NUMBER --wait=false' } }
}
```

**Durable fix 5: declare the exceptions.** A release whose data cannot be read by N−1 carries an explicit "roll-forward only" marker in its change record, with the reason, the fix-forward plan, and a longer canary. These should be rare, and the review asks why the change could not be split.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Flag off | Seconds; no restart; partial (one feature) | Only covers flagged behaviour; off path must read on-path data | First choice when the regression is behind a flag |
| Roll back artifact plus configuration | Minutes; returns to a known-good state without understanding the bug | Requires N−1 compatibility; reverts unrelated good changes in the release | Default when the fault correlates with a deploy and the release is marked reversible |
| Roll forward with a fix | Works when data is already incompatible; keeps other changes | Needs diagnosis and a new build under pressure; a second untested change | Irreversible releases; trivial and understood fixes; fast pipeline (minutes) |
| Two-step release (reader, then writer) | Every writer release has a safe rollback target | Two releases per change; discipline; slower for small teams | Any change to persisted or published data |
| Restore data from backup | Removes N's data entirely | Loses legitimate writes since the backup; long | Almost never for this purpose; corruption only |
| Dual write old and new formats | Old readers keep working throughout | Write-path complexity; consistency between the two forms | Long migrations with many independent readers |

### How the fix itself can fail

- **The tolerant reader hides data loss.** Mapping unknown values to `UNKNOWN` and continuing can silently skip orders. Guardrail: count and alert on unknown values; never persist `UNKNOWN`; make handlers explicit about it.
- **The rollback rehearsal tests the wrong thing.** If the load step does not exercise the new write paths (flags off, feature not driven), N writes nothing new and the test passes vacuously. Guardrail: rehearsal runs with the release's flags on and asserts that new-format data exists before rolling back.
- **Rollback of configuration reverts an emergency change.** Someone raised a limit during an incident last week, directly in the cluster; the chart rollback removes it. Guardrail: no out-of-band configuration; drift detection (GitOps diff) alerts on manual edits.
- **Automatic rollback loops or thrashes.** Automation reverts on a metric that is bad for an unrelated reason, then the next deploy reverts again. Guardrail: automatic rollback only inside the rollout window, once per release, with a human page.
- **Schema is rolled back too.** A "down" migration that drops a column deletes data N wrote. Guardrail: schema only moves forward; rollback of code is made possible by expand–contract, not by down migrations (O13, D40).
- **Rollback during a rolling deploy** leaves three populations (N−1 original, N, N−1 restarted) for a few minutes. That is fine exactly when N−1 compatibility holds, and a mess otherwise.

### Follow-ups

**1.** Five conditions. (a) Data: N−1 can read every row, document, cache entry and message N wrote, and N−1's writes satisfy the current schema (expand–contract; no contract step until the next release is stable). (b) Interfaces: N−1 still honours every API and event contract that consumers started relying on while N was live; if N added an endpoint and a consumer has already begun calling it, rolling back the provider breaks the consumer, so new capabilities are released behind flags until all parties are deployed (O15). (c) Configuration and secrets: the configuration N−1 needs is recoverable and applied together with it. (d) Artifact: the exact N−1 image still exists (immutable tags or digests, registry retention longer than the rollback horizon) and its dependencies still do (a rotated credential or a decommissioned downstream version defeats this). (e) Operations: the rollback is a single well-known command that has been run recently, takes a known time, and capacity exists to do it (surge quota). If any one of these is false for a release, it is roll-forward only and should be labelled so.

**2.** Roll forward when going back is not possible or not safer: the release included an irreversible step (a contract migration, a destructive data transformation, a one-way message format change, a third-party cut-over); when the fault is in data rather than code, so that old code would process the same bad data; when the fix is small, understood and can be through the pipeline in less time than the rollback takes; when the release also contains a security fix that must not be withdrawn; or when the rollback target is itself old and unknown because several releases have gone out since. Roll-forward has a precondition that teams forget: a fast, reliable pipeline. If producing a new artifact takes 45 minutes (O02), roll-forward is a slow option under pressure. Disabling a feature by flag is technically a roll-forward of configuration and should be considered before either.

**3.** Give the deployable unit one identity. The artifact is built once and promoted unchanged; the chart or manifest version pins the image digest and contains the non-secret configuration; environment-specific values live in the same repository as overlays and are released through the same pipeline. A deploy is then "set environment E to release R", and rollback is "set E to R−1". Schema is the exception because it moves forward only: each release declares the minimum and maximum schema version it works with, the pipeline refuses to deploy a release whose range does not include the current schema, and migrations are split so that N and N−1 both work with the schema at every step (O13). Secrets are referenced by path and version. Anything that must change at runtime without a release goes through the flag system, which has its own versioning and audit. The test of the design is a question: "what exactly was running at 14:05 last Tuesday?" should be answerable with one release identifier and one flag snapshot.

**4.** At three levels. In the pipeline, per release: the rehearsal stage above, which deploys N−1, migrates, upgrades to N, drives traffic that exercises new write paths, rolls back and runs N−1's test suite, then scans logs for deserialisation and SQL errors. Also a mixed-version test (half the instances on each version) because a rolling deploy is a partial rollback in progress. In staging or production, periodically: actually roll back a low-risk release during working hours and measure time to restore; a rollback that has not been executed for six months should be assumed broken. And in review: a checklist item on every change that touches persisted or published data ("what can N−1 not read?"). Contract and schema compatibility checks (Avro/Protobuf compatibility modes in a schema registry set to include forward compatibility, OpenAPI diff) catch a class of these statically.

**5.** Decide before the incident, write it down, and give one person the authority (the incident commander, O38). A workable rule: if user impact started within N minutes of a change (deploy, flag, configuration, migration) to this service or a direct dependency, revert that change first, without waiting for a root cause, unless the release is marked roll-forward only. Time-box diagnosis: if no mitigation is in progress ten minutes after the incident is declared, roll back. Order of preference: flag off, then artifact-plus-configuration rollback, then roll forward. Capture evidence before reverting where it costs seconds (a heap or thread dump from one instance, keep one bad pod out of rotation), but never delay mitigation for it. The debate in O38 lasted an hour because the rule did not exist; the purpose of the rule is to remove the need for courage.

### What a weak answer misses

- Rollback reverts code only; data, messages, caches, schema and separately managed configuration stay at the new state, so forward compatibility of N−1 is the actual requirement.
- New enum values and fields must be released readers-first; a tolerant reader must also avoid writing back what it did not understand.
- Configuration changed through a separate path cannot be rolled back coherently; it has to be versioned with the artifact.
- Rollback is only real if it is rehearsed automatically with data written by the new version.
- Some releases are legitimately irreversible; the failure is not declaring them and not having a roll-forward plan.

Related: O10 (blue/green reversibility), O11 (flags as first mitigation), O13 (migration ordering), O15 (API and event compatibility), O38 (mitigation-first rule), D40 (online schema change mechanics), S37 (API versioning), C37 (event schema evolution).

---

## O13 — Forty pods ran the same migration

### The 60-second answer

Running migrations at application start couples three things that have different lifecycles: a schema change that must happen exactly once and may take 15 minutes, a process start that must finish within a probe deadline of a few minutes, and a fleet of 40 replicas that all try at once. The lock makes it correct in the narrow sense (one migrator), but every other pod is now blocked on a 15-minute operation with a 5-minute deadline, and the migrating pod is subject to the same deadline, so the orchestrator kills the migration itself. I would take migrations out of application start entirely: the application runs with `spring.flyway.enabled=false` and a role that cannot execute data definition language (DDL); a dedicated pipeline stage runs one migration Job, with its own credentials and its own timeout, before the rollout starts, and the rollout does not begin unless the Job succeeded. Migrations in that Job are short, backward compatible and safe to re-run. Long operations such as index builds on large tables and backfills are separate, resumable, online operations that are not tied to a deploy at all. Recovery from a killed migration is a documented procedure: check what was applied, clean up invalid objects, release the lock, re-run. Ordering follows expand–contract so that the application version before and after both work at every step.

### Mechanism from first principles

**What happens at start.** With Spring Boot, Flyway or Liquibase runs during application-context initialisation, before the embedded web server accepts requests, so health endpoints do not answer until migration finishes. The tool takes a database-level lock so that concurrent starters serialise:

- Flyway records applied versions in `flyway_schema_history` and takes a lock while migrating. On PostgreSQL, recent versions use an advisory lock, transaction-scoped by default (`flyway.postgresql.transactional.lock=true`). An advisory lock belongs to a database session, so when the session ends the lock is released.
- Liquibase sets `LOCKED = true` in the single row of `DATABASECHANGELOGLOCK` and commits. That is ordinary data. If the process dies, the row stays locked until someone clears it.

**The timeline with the scenario's numbers.** Assume a start-up probe allowing 300 s (`failureThreshold: 30`, `periodSeconds: 10`) and the 15-minute (900 s) index build. A Deployment of 40 replicas with the default `maxSurge` and `maxUnavailable` of 25% starts up to 20 new pods at once while 30 old pods keep serving.

```
 t=0s     20 new pods start; pod-1 wins the lock and begins CREATE INDEX (needs 900 s)
          pods 2..20 block in "waiting for lock"; none answers its probe
 t=300s   start-up deadline: kubelet kills pods 2..20 AND pod-1 (it has not started either)
          pod-1's JVM gets SIGTERM, then SIGKILL after the grace period; its connection drops
 t=300s+  restarts with back-off (10 s, 20 s, 40 s ... capped at 5 min); whoever wins the lock
          starts the same 900 s index build from zero
 t=600s   killed again.  A 900 s job under a 300 s deadline never finishes: livelock.
```

In 15 minutes each waiting pod is killed about three times. The rollout never progresses, capacity sits at 75%, and the database does repeated, wasted work.

**What the killed migration leaves behind** depends on the database and the statement:

| Case | State after the migrator is killed |
|---|---|
| PostgreSQL, plain `CREATE INDEX` inside a transaction | Rolled back when the backend notices the client is gone, which may be only after the statement finishes. Until then the backend keeps running, holds a lock that blocks writes to the table, and (with Flyway) still holds the advisory lock. So restarted pods continue to wait behind a session nobody owns |
| PostgreSQL, `CREATE INDEX CONCURRENTLY` | Cannot run in a transaction. If interrupted it leaves an index marked `INVALID`, which is not used for queries but is maintained on every write. It must be dropped before retrying |
| MySQL (DDL commits implicitly) | Statements before the kill are permanent, later ones never ran, and the history table may have no row for the migration. Re-running fails with "Duplicate column name" or similar. This is the scenario's "half-changed" |
| Liquibase, any database | `DATABASECHANGELOGLOCK.LOCKED` remains true. Every later starter logs "Waiting for changelog lock...." and fails after the lock wait time (5 minutes by default) with "Could not acquire change log lock. Currently locked by ..." |

**A further structural problem.** Migration at start runs with the application's database credentials, so the application's runtime role must be able to create, alter and drop objects. An SQL injection or a bug in the service then has DDL rights for its whole lifetime, to serve a need that exists for seconds per release.

### Diagnosis

1. **Why pods are not starting.** `kubectl describe pod` shows the cause of restarts; logs show what the process was doing.

```
kubectl -n prod get pods -l app=orders        # RESTARTS column climbing on all new pods
kubectl -n prod describe pod orders-7c9d-x2k | grep -A3 -E 'Last State|Warning'
  Last State:  Terminated   Reason: Error   Exit Code: 143      (128 + 15 = SIGTERM)
  Warning  Unhealthy  Startup probe failed: connection refused

kubectl -n prod logs orders-7c9d-x2k --previous | grep -iE 'flyway|liquibase' | tail
  Liquibase: Waiting for changelog lock....                                  (Liquibase)
  Flyway:    Current version of schema "public": 41
             Migrating schema "public" to version "42 - add orders customer idx"   (the migrator only)
```

   Exit code 137 instead of 143 means SIGKILL (grace period exceeded or out of memory).

2. **Who holds the lock, and is that session alive?**

```sql
-- Liquibase
SELECT id, locked, lockgranted, lockedby FROM databasechangeloglock;
--  1 | t | 2026-11-30 14:02:11 | orders-7c9d-abcde (10.4.3.17)     <- a pod that no longer exists

-- Flyway on PostgreSQL: advisory locks and the sessions holding them
SELECT l.pid, a.application_name, a.state, a.xact_start, left(a.query, 60) AS query
FROM pg_locks l JOIN pg_stat_activity a USING (pid)
WHERE l.locktype = 'advisory';

-- anything still running DDL, and what it blocks
SELECT pid, now() - query_start AS running, wait_event_type, left(query, 80)
FROM pg_stat_activity WHERE query ILIKE 'create index%' OR query ILIKE 'alter table%';
SELECT pid, pg_blocking_pids(pid) AS blocked_by, left(query, 60)
FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0;
```

3. **What was applied.**

```sql
SELECT installed_rank, version, description, success, execution_time
FROM flyway_schema_history ORDER BY installed_rank DESC LIMIT 5;       -- success = false: failed row

SELECT c.relname AS index, i.indisvalid, i.indisready
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE NOT i.indisvalid;                                                -- leftovers of CONCURRENTLY

SELECT phase, blocks_done, blocks_total FROM pg_stat_progress_create_index;   -- a build still running
```

   Then compare the actual schema (`\d orders`) with each statement of the migration file to find how far it got.

4. **How long will it take next time?** Table size and write rate decide whether an operation belongs in a deploy at all: `SELECT pg_size_pretty(pg_total_relation_size('orders')), reltuples::bigint FROM pg_class WHERE relname = 'orders';`

### Fix

**Immediate mitigation.** Stop the storm, then repair deliberately.

```bash
kubectl -n prod rollout undo deployment/orders        # old pods do not migrate; capacity returns
```

Then: confirm no migration session is still running (query above; `SELECT pg_cancel_backend(pid)` if one is orphaned), drop invalid indexes (`DROP INDEX CONCURRENTLY IF EXISTS ix_orders_customer;`), release the tool's lock (`liquibase release-locks`, or for Flyway check the history table and run `flyway repair` if a failed row exists), and run the migration once, by hand, from a job with no start-up deadline. Only then redeploy.

**Durable fix 1: the application does not migrate and cannot.**

```properties
# application.properties
spring.flyway.enabled=false
```

```sql
-- one-off, by an administrator
CREATE ROLE orders_owner NOLOGIN;                       -- owns all objects
CREATE ROLE orders_migrator LOGIN IN ROLE orders_owner; -- used only by the migration Job
CREATE ROLE orders_app LOGIN;                           -- used by the service: DML only
GRANT USAGE ON SCHEMA orders TO orders_app;
ALTER DEFAULT PRIVILEGES FOR ROLE orders_owner IN SCHEMA orders
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO orders_app;
ALTER DEFAULT PRIVILEGES FOR ROLE orders_owner IN SCHEMA orders
  GRANT USAGE, SELECT ON SEQUENCES TO orders_app;
ALTER ROLE orders_migrator SET lock_timeout = '5s';     -- never queue behind long transactions
```

The migrator connects and runs `SET ROLE orders_owner` (Flyway `initSql`) so objects have one owner. The application optionally checks at start that the schema is at least the version it needs and fails fast with a clear message if not; that is a read, not a migration.

**Durable fix 2: one migration Job, before the rollout.** As a Helm hook (an Argo CD `PreSync` hook or an explicit pipeline stage is equivalent):

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: orders-migrate-{{ .Release.Revision }}
  annotations:
    "helm.sh/hook": pre-install,pre-upgrade
    "helm.sh/hook-weight": "-5"
    "helm.sh/hook-delete-policy": before-hook-creation,hook-succeeded
spec:
  backoffLimit: 0                    # do not blindly retry a failed migration
  activeDeadlineSeconds: 600         # migrations in the deploy path are short by policy
  ttlSecondsAfterFinished: 86400
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: flyway
          image: "registry.example/orders-migrations@{{ .Values.migrations.digest }}"  # built from the same commit
          args: ["migrate"]
          env:
            - { name: FLYWAY_URL, value: "jdbc:postgresql://orders-db:5432/orders" }
            - { name: FLYWAY_USER, valueFrom: { secretKeyRef: { name: orders-migrator, key: username } } }
            - { name: FLYWAY_PASSWORD, valueFrom: { secretKeyRef: { name: orders-migrator, key: password } } }
            - { name: FLYWAY_INIT_SQL, value: "SET ROLE orders_owner" }
            - { name: FLYWAY_POSTGRESQL_TRANSACTIONAL_LOCK, value: "false" }   # required for CONCURRENTLY
            - { name: FLYWAY_CONNECT_RETRIES, value: "5" }
```

Two things to know about hooks. A pre-upgrade hook runs before the release's other resources are updated, so a Secret or ConfigMap the Job needs must already exist or be a hook with a lower weight. And Helm waits for the hook only up to `--timeout` (five minutes by default), which is another reason long operations do not belong here.

As an explicit pipeline stage, which makes the gate visible and avoids the Helm timeout:

```groovy
stage('Migrate (expand)') {
  options { lock(resource: "db-orders-${params.ENV}") }     // one migration per database at a time
  steps {
    sh '''
      set -euo pipefail
      kubectl -n $NS create -f k8s/migrate-job.yaml          # uses generateName
      job=$(kubectl -n $NS get jobs -l app=orders-migrate --sort-by=.metadata.creationTimestamp -o name | tail -1)
      kubectl -n $NS wait --for=condition=complete --timeout=600s "$job" \
        || { kubectl -n $NS logs "$job" --tail=200; exit 1; }
    '''
  }
}
stage('Rollout') { steps { sh 'helm upgrade orders ./chart -n $NS --wait --timeout 10m' } }
```

**Durable fix 3: migrations that are safe to interrupt and re-run.**

```sql
-- V42__add_orders_customer_idx.sql
-- companion file V42__add_orders_customer_idx.sql.conf contains:  executeInTransaction=false
SET lock_timeout = '5s';
DROP INDEX CONCURRENTLY IF EXISTS ix_orders_customer;        -- removes an INVALID leftover from a failed attempt
CREATE INDEX CONCURRENTLY ix_orders_customer ON orders (customer_id);
```

`CREATE INDEX CONCURRENTLY IF NOT EXISTS` alone is not enough: an invalid index with that name exists, so the statement is skipped and the migration "succeeds" with a useless index. Liquibase expresses the same thing with `runInTransaction="false"`:

```xml
<changeSet id="42-orders-customer-idx" author="checkout" runInTransaction="false">
  <sql>DROP INDEX CONCURRENTLY IF EXISTS ix_orders_customer</sql>
  <sql>CREATE INDEX CONCURRENTLY ix_orders_customer ON orders (customer_id)</sql>
  <rollback>DROP INDEX CONCURRENTLY IF EXISTS ix_orders_customer</rollback>
</changeSet>
```

One statement that can fail per migration, on databases where DDL is not transactional, so that "partly applied" cannot occur.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Migrate at application start | Zero pipeline work; schema and code always move together in development | Start-up coupled to DDL duration; N racers; DDL rights at runtime; killed migrations | Local development, tests, single-instance tools |
| Init container on every pod | No change to the application image's start; still automatic | Still N racers and still bound by pod start time; still needs DDL credentials in every pod | A small step up; not at 40 replicas |
| Helm pre-upgrade or Argo CD PreSync hook Job | Exactly one runner; rollout blocked on success; versioned with the chart | Hook timeout; hook ordering with Secrets; failure handling is Helm's | Default for short migrations |
| Explicit pipeline stage running a Job | Visible gate, own timeout, lock per database, logs in the pipeline | Pipeline needs cluster access to create the Job (or delegates to a GitOps hook) | When you want approvals or a longer window; multi-cluster rollouts sharing one database |
| Out-of-band online schema change, scheduled | No deploy coupling; throttled; resumable | Separate tooling and tracking; app must tolerate "before" and "after" for hours or days | Large tables, backfills, anything over a few minutes (D40) |

### How the fix itself can fail

- **The Job succeeds but the application was built against a different migration set.** Guardrail: the migrations image is built from the same commit and pinned by digest in the same chart; the application checks minimum schema version at start.
- **Multi-cluster or multi-region deploys against one database** run the hook once per cluster. The tool's lock serialises them and the second finds nothing to do, which is fine, but a pipeline-level lock per database avoids two different releases migrating concurrently.
- **`backoffLimit: 0` leaves a failed deploy needing a human.** That is intended. Automatic retry of a half-applied migration is how small problems become large ones. Guardrail: migrations are written to be re-runnable so that the human action is "fix cause, re-run".
- **`lock_timeout` makes migrations fail when a long transaction is open.** Better than queueing: a waiting `ALTER TABLE` blocks every later reader and writer of that table behind it. Guardrail: retry with back-off a few times in the Job; find and fix the long transaction.
- **The contract step runs too early.** A column is dropped while N−1 pods still exist or while rollback to N−1 is still on the table. Guardrail: contract migrations are a separate release, at least one stable release later, never in the same pipeline run as the code that stops using the column.
- **Kubernetes evicts the Job's pod** (node drain, spot reclaim). Guardrail: run it on on-demand capacity with a PodDisruptionBudget-insensitive, short job; and again, every migration must survive being killed at any statement.

### Follow-ups

**1.** Six risks. (a) Start time becomes a function of migration time, so probes kill pods, as in the scenario; raising the probe deadline to cover the worst migration also delays detection of pods that are really stuck. (b) Concurrency: N replicas race; the lock makes one win, but the rest wait and consume their deadline, and tools differ in what happens to the lock when the winner dies. (c) Privilege: the runtime role needs DDL. (d) Rolling deploys: the migration is applied when the first new pod starts, while most pods still run old code, so the migration must already be compatible with N−1, which nobody checks. (e) Scaling and restarts become schema events: an autoscaler adding a pod at 3 a.m., or a pod restarting after a node failure, can attempt a migration if a new version's image is what gets scheduled, and a rollback to N−1 starts pods whose migration tool sees a schema newer than its scripts (Flyway's validation fails on an applied migration it does not know unless configured to ignore it). (f) Failure handling is implicit: nobody is watching the migration, there is no single log, and the outcome is spread over 40 crash loops.

**2.** As a single, explicit step between "artifact built" and "rollout started": a Kubernetes Job launched by the pipeline, a Helm pre-upgrade hook, or an Argo CD PreSync hook. An init container is better than in-process only in that it separates the image and credentials; it still runs once per pod, so I do not use it for fleets. Credentials: a dedicated migrator role that owns the schema objects, available only to the Job (its own Secret, own service account, ideally short-lived credentials issued by the secrets manager for the duration of the Job). The application role has data manipulation rights only: no `CREATE`, `ALTER`, `DROP`, no ownership. The migrator role has a `lock_timeout` set and no superuser rights. Network policy can restrict the migrator's path to the database. For audit, the Job's logs and the tool's history table give who ran what and when, tied to a pipeline run and a commit.

**3.** By taking them out of the deploy. A rule of thumb: the deploy-path Job has a hard limit (a few minutes); anything that might exceed it is an operational change with its own schedule. Index builds use the online form (`CREATE INDEX CONCURRENTLY` on PostgreSQL; online DDL or tools such as gh-ost or pt-online-schema-change on MySQL; mechanics in D40) and are run ahead of the release that needs them. Backfills run as batched, throttled, resumable jobs (primary-key ranges of a few thousand rows, commit per batch, pause when replication lag or load rises, progress stored in a table), not as one `UPDATE` in a migration. The application is written to work before, during and after: the new index is an optimisation until it is valid; the new column is nullable and dual-written until the backfill completes; the constraint is added `NOT VALID` and validated later. The release that depends on the long operation checks for its completion as a precondition (for example, "index exists and is valid") and refuses to deploy otherwise.

**4.** Follow a fixed procedure. Stop new attempts (pause the rollout, prevent pods from migrating). Find out whether a database session from the dead migrator is still running, and cancel it if so. Establish exactly what was applied by comparing the schema with the migration, statement by statement; look for invalid indexes and unvalidated constraints. Bring the schema to a clean point, either forward (apply the remaining statements by hand) or back (drop what was partly created), and prefer forward. Fix the tool's bookkeeping: `flyway repair` removes failed entries from the history table on databases without transactional DDL; `liquibase release-locks` (or, as a last resort, `UPDATE DATABASECHANGELOGLOCK SET LOCKED = false, LOCKGRANTED = NULL, LOCKEDBY = NULL WHERE ID = 1`) clears a stuck lock, but only after confirming that nothing is still running, because releasing a lock that a live migrator holds lets a second one in. Re-run through the normal Job. Prevention is in how migrations are written: idempotent statements (`IF NOT EXISTS`, drop-then-create for invalid indexes), one non-transactional statement per migration, and transactional DDL where the database supports it.

**5.** With expand–contract, across at least three releases, so that at every moment the running code versions (N−1 and N during a rollout, and N−1 again after a rollback) all work with the current schema. Expand: add the new column, table or index in a backward-compatible way (nullable, defaulted, not yet required); this migration ships before or with release N and is harmless to N−1. Migrate: N writes both old and new, reads old (or new with fallback); a backfill fills history; a later release switches reads. Contract: only when no running or rollback-eligible version uses the old structure, a separate release drops it. The pipeline enforces the ordering mechanically: migrations are tagged expand or contract; the migrate stage before rollout applies only expand migrations; contract migrations run in a separate, later pipeline and are rejected if the previous application release is still within its rollback window; a linter (for example a rule set that flags `DROP COLUMN`, `RENAME`, `SET NOT NULL`, or a non-concurrent index in the expand set) fails the build. A test deploys N−1 against the migrated schema and runs its suite, which is the rollback rehearsal of O12.

### What a weak answer misses

- The pod running the migration is subject to the same start-up deadline as the pods waiting for it, so the migration itself is killed, repeatedly.
- What a killed migration leaves behind depends on the tool and database: a stuck Liquibase lock row, an invalid concurrent index, partly applied MySQL DDL, or an orphaned PostgreSQL session still holding locks.
- Moving migration to a Job fixes the race but not long operations; those need to leave the deploy path altogether.
- The runtime role should not have DDL rights; start-up migration forces it to.
- A migration applied before rollout must be compatible with the old code, and contract steps must wait until rollback to the old code is no longer needed.

Related: O07 (idempotent, resumable deploy steps and per-environment locks), O10 (blue/green and shared schema), O12 (rollback compatibility), O15 (expand–contract for APIs), D40 (online schema change mechanics).

---

## O14 — Quarterly releases and a change freeze

### The 60-second answer

The organisation is treating the cause as the cure. Each quarterly release carries about 400 changes, and the probability that a batch of 400 contains at least one defect is close to certain; when it fails, finding the responsible change among 400, written up to three months ago, is slow, and rolling back means withdrawing all 400. More approvals and longer freezes make the batch bigger and the next release riskier. The published delivery-performance research (the DORA programme and the book "Accelerate") finds that throughput and stability improve together, and that approval by an external board is not associated with better stability. I would not argue this as ideology. I would baseline the four delivery metrics for this organisation, show the batch-size arithmetic with its own incident history, and propose a controlled experiment: one service, with the audit and risk functions as co-designers, moving to small, frequent releases in which every control the regulator cares about (segregation of duties, approval, testing, traceability) is enforced by the pipeline and produces better evidence than the board does today. The change board keeps authority over the change process and over high-risk changes, and stops reviewing individual low-risk ones. Then expand on results, not on belief.

### Mechanism from first principles

**Batch size and the probability of failure.** Let p be the probability that one change causes a production incident. If changes fail independently, the probability that a release of n changes contains at least one failing change is 1 − (1 − p)^n.

| p per change | n = 1 | n = 10 | n = 400 |
|---|---|---|---|
| 0.5% | 0.5% | 4.9% | 86.5% |
| 1% | 1% | 9.6% | 98.2% |
| 2% | 2% | 18.3% | 99.97% |

With p = 1%, 0.99^400 = e^(400 × ln 0.99) = e^(−4.02) ≈ 0.018, so 98.2% of quarterly releases contain a failing change. "Each release has caused a major incident" is the expected result, not bad luck. Note that the total number of defects shipped per year is the same either way (about 16 at 1,600 changes a year). What changes is everything that happens after a defect ships.

**Detection and diagnosis.** A failure after a release of one change has one suspect. A failure after 400 has 400 suspects and 400 × 399 / 2 = 79,800 possible pairwise interactions. Even a perfect bisection needs log2(400) ≈ 9 deploy-and-test cycles, and bisection assumes changes can be separated, which after three months of merging they cannot. The authors of the changes are up to 90 days removed from the code. Time to restore therefore grows with batch size.

**Remediation.** Rolling back a single change withdraws that change. Rolling back the quarterly release withdraws 399 good changes, some of which other systems and customers already depend on, plus one bad one. In practice that makes rollback unacceptable, so the fix is a hurried patch on top of a large unstable release, which is a second untested change.

**Feedback delay.** With quarterly releases a change waits on average about 45 days from merge to production, plus the 14-day freeze: roughly two months before its author learns whether it works. Four freezes of two weeks are eight weeks a year, 15% of the calendar, in which nothing ships; work accumulates behind the freeze and lands in the next batch.

**The loop that produced this.**

```
   incident after release
          |
          v
   "more control": more approvals, longer freeze
          |
          v
   fewer release opportunities --> more changes per release (bigger n)
          |
          v
   higher P(failure), slower diagnosis, harder rollback
          |
          +-----------> incident after release
```

A change board reviewing 400 changes in a meeting cannot inspect them. If it spends two hours, each change gets 18 seconds. The board is not assessing risk; it is recording that a meeting occurred. The controls that do reduce risk (review by someone who understands the code, automated tests, progressive exposure with automatic rollback) happen elsewhere or not at all.

**What the research says, stated carefully.** The DORA research (Forsgren, Humble and Kim, "Accelerate", 2018, and the annual State of DevOps reports) measures deployment frequency, lead time for changes, change failure rate and failed deployment recovery time (formerly "time to restore", often called MTTR, mean time to restore). Its consistent finding is that the best performers do well on both throughput and stability; there is no observed trade-off between them. It also reports that approval by an external body such as a change advisory board was negatively correlated with lead time, deployment frequency and restore time, and had no correlation with change failure rate; in other words it slowed delivery without improving stability. Peer review within the team performed better. These are survey-based correlations across many organisations, not a controlled experiment in this one, which is why the proposal below is to measure it here.

### Diagnosis

This is a case to be made with the organisation's own data. Gather:

1. **The four delivery metrics, per service, for the last four to eight quarters.** Deployment frequency and lead time from the version-control and deployment systems (first commit or merge timestamp to production deploy timestamp). Change failure rate and recovery time from the incident system joined to releases.

```sql
-- lead time for changes, per release (commits joined to the deploy that shipped them)
SELECT d.release_id,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY d.deployed_at - c.merged_at) AS median_lead_time,
       max(d.deployed_at - c.merged_at)                                         AS worst_lead_time,
       count(*)                                                                 AS changes_in_release
FROM deploys d JOIN commits c ON c.release_id = d.release_id
WHERE d.environment = 'production'
GROUP BY d.release_id ORDER BY d.release_id;
```

   Expected picture: about 4 deploys a year, median lead time 6–8 weeks, change failure rate 100% at release level, recovery in hours to days.

2. **Incident anatomy for the last eight releases.** For each: which change caused it, how long it took to identify that change, whether rollback was considered and why not, and whether the change board had flagged the change. If the board flagged none of the eight causes, that is the strongest single fact in the case.

3. **Emergency changes.** Count the out-of-cycle hotfixes and how they were approved. Regulated organisations with quarterly releases usually have a busy emergency path with weaker controls than the normal one. Auditors care about this.

4. **The control inventory.** With the compliance team, list the actual obligations (from the applicable regulations and the internal control framework, not from habit): who may approve, what must be separated, what evidence must be retained and for how long. Most frameworks specify outcomes such as authorisation, segregation of duties, testing and traceability, and do not prescribe a meeting or a cadence.

5. **Cost of the freeze.** Engineer-weeks spent on release preparation, merge conflicts, regression cycles and hotfix rework per quarter.

### Fix

**Recommended model.** Small releases of a single service at a time, at least weekly to start, with controls enforced by the platform. In ITIL (the IT service-management framework) terms, routine low-risk changes become *standard changes*: pre-approved as a category because the process that produces them has been assessed, rather than individually reviewed. The change board approves the pipeline and its controls, reviews exceptions and high-risk changes, and audits samples.

**Controls, mapped.**

| Control objective | Today | Automated equivalent | Evidence produced |
|---|---|---|---|
| Authorisation of change | Board sign-off for the batch | Pull request approved by a qualified reviewer who is not the author; code-owner rules | Review record tied to the commit |
| Segregation of duties | Developers cannot deploy; operations team does | No individual can both author and approve; nobody deploys by hand; only the pipeline identity has production rights | Branch-protection settings, access reports, pipeline logs |
| Testing before release | Two-week manual regression | Automated suites, quality gate, security and dependency scans as required checks | Test and scan reports attached to the build |
| Traceability | Release notes | Commit linked to ticket; artifact digest linked to commit; deploy linked to artifact | Immutable provenance and deploy log |
| Integrity of what is deployed | Trust | Artifact built once, signed, promoted unchanged; deploy verifies signature | Signature and attestation |
| Controlled exposure | Big-bang at 2 a.m. | Canary with automated analysis and rollback (O09) | Rollout record and metrics |
| Emergency change | Verbal approval | Same pipeline, expedited review, mandatory retrospective review | Flagged change record |

Branch protection as code, so the control itself is reviewable (Terraform with the GitHub provider; check attribute names against the provider version you use):

```hcl
resource "github_branch_protection" "main" {
  repository_id  = github_repository.payments.node_id
  pattern        = "main"
  enforce_admins = true                      # administrators cannot bypass
  allows_force_pushes     = false
  required_linear_history = true

  required_pull_request_reviews {
    required_approving_review_count = 1
    require_code_owner_reviews      = true
    dismiss_stale_reviews           = true   # new commits invalidate the approval
    require_last_push_approval      = true   # the last pusher cannot be the approver
  }
  required_status_checks {
    strict   = true
    contexts = ["ci/build-test", "ci/quality-gate", "ci/dependency-scan"]
  }
}
```

The pipeline assembles the change record so nobody writes it by hand:

```groovy
pipeline {
  agent { label 'ephemeral' }
  options { disableConcurrentBuilds() }
  stages {
    stage('Build and test')  { steps { sh './gradlew clean build' } }
    stage('Quality gate')    { steps { withSonarQubeEnv('sonar') { sh './gradlew sonar' }
                                       timeout(time: 10, unit: 'MINUTES') { waitForQualityGate abortPipeline: true } } }
    stage('Image, SBOM, sign') { steps { sh './ci/build-image.sh && ./ci/sbom.sh && ./ci/sign.sh' } }
    stage('Change record') {
      steps {
        sh '''
          set -euo pipefail
          ./ci/change-record.sh \
            --commit "$GIT_COMMIT" --artifact "$(cat image.digest)" \
            --reviewers "$(./ci/pr-approvers.sh "$GIT_COMMIT")" \
            --tests build/reports --scans build/scan \
            --risk "$(./ci/classify-risk.sh)" > change-record.json
          ./ci/assert-author-not-approver.sh change-record.json
          ./ci/publish-evidence.sh change-record.json       # write-once (object-locked) storage
        '''
      }
    }
    stage('Deploy: standard change') {
      when { expression { readJSON(file: 'change-record.json').risk == 'standard' } }
      steps { sh './ci/deploy-canary.sh production' }
    }
    stage('Deploy: normal change (needs approval)') {
      when { expression { readJSON(file: 'change-record.json').risk != 'standard' } }
      steps {
        timeout(time: 4, unit: 'HOURS') { input message: 'Change approver sign-off', submitter: 'change-approvers' }
        sh './ci/deploy-canary.sh production'
      }
    }
  }
}
```

(`readJSON` comes from the Pipeline Utility Steps plugin; keep approval waits outside agents, as in O07.)

**Rollout.** Described under follow-up 5; in short: baseline, one pilot service with auditors involved, prerequisites built there first, results published, standard-change category formally approved, then expansion by service risk tier. The freeze is not abolished by decree; it shrinks as the evidence accumulates.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Keep quarterly releases, add approvals | Familiar; looks like control | Larger batches, higher failure probability, slower recovery; the last several quarters are the evidence | Never as a response to incidents |
| Monthly releases, same process | Batch drops to about 130; modest improvement; little organisational change | 1 − 0.99^130 ≈ 73% still fail; manual regression now happens 12 times a year | A transitional step where automation does not yet exist |
| Per-service weekly release trains | Small batches, predictable cadence, easy for risk teams to accept | Still batches; a train can be held by one bad change | First target for the pilot |
| Continuous delivery with standard changes | Smallest batch, fastest feedback, single-change rollback | Requires test automation, progressive delivery, monitoring and trunk-based development first | Services that have the prerequisites |
| Decouple deploy from release with flags | Code ships continuously; business release stays scheduled and controlled | Flag discipline (O11) | Where the release date is a commercial or regulatory event |

### How the fix itself can fail

- **Frequent deploys without the prerequisites.** Shipping weekly with no automated tests and no fast rollback produces the same defects with more ceremony. Guardrail: entry criteria per service (test coverage of critical paths, canary, tested rollback, alerting) before it leaves the quarterly cycle.
- **Review becomes a rubber stamp.** Peer review replaces the board in name only. Guardrail: small pull requests, code owners, sampling audits of approvals, and metrics on review latency and size.
- **Auditors reject the evidence.** The control is real but the evidence is not in a form they accept. Guardrail: design evidence with internal audit from the first week; rehearse an audit walk-through on the pilot.
- **Privileged bypass.** Administrators can still push or deploy directly. Guardrail: `enforce_admins`, break-glass accounts with alerting and mandatory post-review, periodic access recertification.
- **The pilot is unrepresentative.** A simple stateless service proves little about the core system. Guardrail: choose a pilot that matters and has a database, and state in advance what result would count as failure.
- **Metrics are gamed.** Deploy frequency is inflated by trivial deploys; incidents are reclassified. Guardrail: report the four metrics together, with definitions fixed at baseline.
- **Shared database or shared release artefacts** make services inseparable, so "one service" cannot be released alone. Guardrail: this is a finding about architecture (O15) and goes on the prerequisite list.

### Follow-ups

**1.** Risk per release rises steeply with batch size for four independent reasons. Probability: 1 − (1 − p)^n approaches 1 as n grows (98% at n = 400, p = 1%). Interaction: the number of possible pairwise interactions grows with n², and large batches are tested as a whole only once, at the end. Diagnosis: the search space for the cause is n, and the context is stale. Remediation: rollback withdraws the entire batch, so it is avoided, and recovery relies on forward fixes. Small batches do not reduce the number of defects written; they reduce the blast radius and the time to detect, attribute and reverse each one. There is also a queueing effect: infrequent release opportunities cause people to rush changes in before the cut-off, which raises p exactly when n is largest. The argument to leadership is that a release of one change with a 1% failure rate and a five-minute rollback is a much smaller risk event than a release of 400 with a 98% failure rate and no rollback, and that the organisation can choose which kind to have.

**2.** The four DORA metrics, per service and in aggregate: deployment frequency, lead time for changes (commit or merge to production), change failure rate (share of deployments that cause a failure needing remediation), and failed deployment recovery time. Recent DORA reports have also discussed a rework-rate measure; check the current report before quoting it. I would add a few local measures that make the case concrete: batch size (changes per release), time to identify the causing change in each incident, number and share of emergency changes, freeze duration, and engineer time spent per release on stabilisation. Definitions must be fixed at the baseline and computed from systems of record, not self-reported. Measure before changing anything, because without a baseline the pilot cannot demonstrate improvement, and present throughput and stability together so neither is improved at the other's expense.

**3.** Start from the objective. Segregation of duties exists so that no single person can put an unauthorised change into production. It does not require a separate department to press the deploy button. The automated form: every change needs approval from someone other than its author (enforced by protected branches, including for administrators, with approvals invalidated by later commits); nobody has standing write access to production; only the pipeline's identity can deploy, and the pipeline definition is itself protected by the same review rule so the author cannot weaken the controls in their own change; artifacts are signed and the deployment verifies the signature and provenance. Evidence is generated per change (who wrote it, who approved it, which tests and scans passed, what was deployed, when, by which pipeline run) and stored immutably for the retention period. Auditors can then test the control on the full population rather than on a sample of meeting minutes. Emergency access exists but is alarmed, time-limited and reviewed afterwards. Involve internal audit in designing this; they generally prefer a preventive automated control to a manual detective one, but they need to see the configuration and the evidence.

**4.** In rough dependency order: version control for everything including configuration and infrastructure; a fast, reliable build that produces one immutable artifact promoted through environments; automated tests trusted enough to replace the manual regression cycle (start with the critical journeys, and fix flakiness, O03); trunk-based development or short-lived branches, because long-lived branches are deferred batches; backward-compatible database changes (O13) and interface changes (O15) so services can deploy independently and roll back; feature flags to separate deploy from release (O11); production-like test environments created from code; progressive delivery with automated health checks and rollback (O09, O12); and monitoring good enough to detect a bad change in minutes (O29, O35). Architecture is a prerequisite too: if all services share one database or must be released together, the batch cannot shrink below "everything", and decoupling becomes part of the plan.

**5.** By making each step small, evidenced and reversible, which is the same principle being advocated. Phase 0 (weeks): baseline the metrics and incident anatomy; agree success measures with engineering, operations, risk and audit leadership. Phase 1 (one quarter): one meaningful service and one willing team; build the prerequisites and the automated controls; run in parallel with the existing process, so the service still goes to the board, but with evidence generated automatically. Phase 2: have the standard-change category approved for that service's routine changes; move to weekly releases; keep the board for its non-standard changes. Phase 3: publish results (failure rate, recovery time, lead time, audit outcome) against the baseline; expand to services in order of readiness, with entry criteria. Phase 4: shorten the freeze for services in the new model, then confine it to those still on the old one. Throughout: never ask leadership to remove a control before its replacement is demonstrably working; frame the change as stronger control and lower risk, in their terms; and give the change board a better job (owning the control framework, risk classification, auditing samples and exceptions) rather than removing it.

### What a weak answer misses

- The batch-size arithmetic: with 400 changes, failure of the release is near-certain at any realistic per-change defect rate, and adding approvals increases the batch.
- The research finding is about external approval boards not improving stability, and it is correlational; the persuasive move is to measure it locally with a pilot, not to quote a book.
- Compliance obligations are about outcomes (authorisation, segregation, evidence), which automation can satisfy better than a meeting; auditors must be partners in the design.
- Frequency without prerequisites (tests, compatibility, progressive delivery, fast rollback) just fails more often.
- The emergency-change path is usually the weakest control in a quarterly organisation and a strong argument for change.

Related: O02 (fast pipelines as a prerequisite), O03 (trustworthy tests), O05 (pipeline security and identities), O07 (approvals without holding executors), O09 (progressive delivery), O11–O13 (flags, rollback, migrations), O15 (independent deployability), O36 (error budget policy as the risk mechanism), O39 (learning from incidents).

---

## O15 — Service A's new version went out before service B's

### The 60-second answer

A release train is the wrong fix: it makes the coupling official and turns three small deployments into one large one. The right fix is to remove the ordering requirement, because an ordering that exists only in a release plan will be violated by automation, by a rollback (which reverses the order), and by every rolling deploy, during which old and new versions of each service run side by side. The rules are few. Providers change first and only additively. Consumers tolerate what they do not understand and do not depend on what is not yet deployed. Nothing is removed until no deployed consumer uses it. Those rules are verified mechanically before each deploy, with consumer-driven contract tests checked against the versions actually running in the target environment (Pact's `can-i-deploy`), plus schema compatibility checks for OpenAPI, Protobuf or Avro. The feature itself is turned on by a flag after all three services are in place, so deployment order no longer matters and "release" is one reversible action. Where a change cannot be made compatible, it is treated as a migration with a versioned interface running in parallel. And if these three services need coordinated changes repeatedly, I would question the service boundaries rather than build a train.

### Mechanism from first principles

**Why ordering is fragile.** Three services can be deployed in 3! = 6 orders. The plan relied on exactly one of them. Independent pipelines triggered by merges choose an order by timing, so the plan depended on a one-in-six event being enforced by a document. Even when the order is respected, it is not atomic:

```
 time ---->
 B   [old old old][old NEW old][NEW NEW NEW]            rolling deploy: mixed versions for minutes
 C                 ............[old NEW][NEW NEW]
 A                              .........[old NEW][NEW NEW]
                                 ^ A(new) may be routed to a B pod that is still old
 rollback of B after A is live:  A(new) -> B(old)  : the forbidden combination again
```

So there are four ways to reach "new A talks to old B": wrong deploy order, a rolling deploy in progress, a rollback of B, and a multi-region rollout where regions are at different versions. An ordering constraint protects against the first only.

**The two failures in the scenario are different.**

1. *A called an endpoint that did not exist.* The consumer depended on a capability before the provider had it. HTTP gives a 404 (or 405); the consumer had no fallback.
2. *A sent a field B rejected.* The provider is a strict reader of requests: validation with `additionalProperties: false`, or a JSON mapper configured to fail on unknown properties (the default in plain Jackson; Spring Boot's auto-configured mapper turns it off). A strict reader converts every additive change by a writer into a breaking change.

**Compatibility is a property of a pair (writer version, reader version).** For request/response APIs both sides write and read:

| Change | Old consumer, new provider | New consumer, old provider | Safe order |
|---|---|---|---|
| Provider adds optional response field | Works if consumer ignores unknown fields | n/a | Any |
| Provider adds endpoint | Unaffected | 404 unless consumer falls back or is flagged off | Provider first, or consumer flagged |
| Consumer sends new optional request field | n/a | Works only if provider ignores unknown fields | Provider tolerance first |
| Provider makes a request field mandatory | Breaks | Fine | Not compatible: use expand–contract |
| Provider removes or renames a field or endpoint | Breaks | Fine | Only after no deployed consumer uses it |
| Enum gains a value in a response | Breaks strict consumers | Fine | Consumers tolerant first (O12) |

For events the same table applies with producer as writer and every consumer as reader, plus the log itself: old events stay readable for the retention period, so new consumers must read old events (C37).

**The principle.** If every change is additive on the provider side and tolerated on the reader side, then for any pair of adjacent versions both directions work, and any deployment order, any rolling mix and any single rollback is safe. The feature's behaviour is then controlled separately, by a flag.

### Diagnosis

For the incident:

1. **Reconstruct the version matrix at the time of failure.** Deploy events per service and environment (deploy markers, `kubectl rollout history`, the deployment log) against the error timeline. The first 404s and 400s on A's outbound calls start at A's deploy time and stop at B's.

```
A outbound:  POST b/v2/allocations        -> 404          (from 10:02, A deployed 10:02, B deployed 10:41)
A outbound:  POST b/v1/orders {"giftWrap":true,...} -> 400 "Unrecognized field \"giftWrap\""
```

2. **Find the strictness.** In B: schema validation settings, `@JsonIgnoreProperties`, `FAIL_ON_UNKNOWN_PROPERTIES`, OpenAPI `additionalProperties`, Protobuf versus JSON. In A: what it does on 404 and 400 (no fallback, retries that make it worse).

3. **Ask why nothing caught it before production.** Was there any automated check that A's expectations were met by the version of B in production? Integration environments usually have the newest of everything, so they test new A against new B, which is the only combination that was never going to fail.

For the system as a whole:

4. **Measure coupling.** From deploy history, count how often these services are deployed within the same hour or referenced by the same ticket; from version control, how often one change set spans them. A high co-change rate is evidence about boundaries (follow-up 5).

5. **Inventory the contracts.** Which interfaces have a machine-readable definition (OpenAPI, Protobuf, Avro), which have consumer contracts, which have neither.

### Fix

**Immediate.** Do not adopt the train. Roll A back or disable the new call path; add a pre-deploy check to A's pipeline that fails if the endpoint is absent in the target environment. Then implement the durable pieces.

**1. Expand–contract for interfaces.** The change in the scenario, done compatibly:

```
 step 1  B: add POST /v2/allocations; accept and ignore unknown request fields     deploy any time
 step 2  C: same treatment for its part                                            deploy any time
 step 3  A: new code path behind flag orders.use-allocations-v2 (default off);
            old path retained                                                      deploy any time
 step 4  can-i-deploy passes for all three; flag on for 1% -> 100%                 release
 step 5  after soak: A removes old path and flag; later B removes /v1 when
            no deployed consumer's contract references it                          contract
```

Steps 1–3 can happen in any order because none changes behaviour. Step 4 is the only ordered step and it is a flag, reversible in seconds.

**2. Tolerant readers, deliberately.** Ignore unknown response fields and unknown event fields. For requests, ignoring an unknown field can be unsafe if the client believes it was honoured, so the provider should ignore unknown *optional* fields and the API guidelines should say that a field which must be understood requires a new endpoint or version (S37).

**3. Consumer-driven contracts, checked against what is deployed.** Consumer side (Pact JVM, JUnit 5):

```java
@ExtendWith(PactConsumerTestExt.class)
@PactTestFor(providerName = "inventory-service")
class AllocationClientPactTest {

    @Pact(consumer = "order-service")
    V4Pact allocate(PactDslWithProvider builder) {
        return builder
            .given("sku 4711 has 5 units")
            .uponReceiving("an allocation request")
                .path("/v2/allocations").method("POST")
                .headers("Content-Type", "application/json")
                .body(new PactDslJsonBody().stringType("sku", "4711").integerType("quantity", 2))
            .willRespondWith()
                .status(201)
                .body(new PactDslJsonBody()
                        .stringType("allocationId")
                        .stringMatcher("status", "ALLOCATED|PENDING", "ALLOCATED"))
            .toPact(V4Pact.class);
    }

    @Test
    @PactTestFor(pactMethod = "allocate")
    void allocates(MockServer mockServer) {
        AllocationClient client = new AllocationClient(mockServer.getUrl());
        assertThat(client.allocate("4711", 2).status()).isEqualTo("ALLOCATED");
    }
}
```

Provider side, verifying every consumer's published expectations against the real service:

```java
@Provider("inventory-service")
@PactBroker                                         // broker URL and token from system properties
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class InventoryProviderPactTest {
    @LocalServerPort int port;

    @BeforeEach
    void target(PactVerificationContext context) {
        context.setTarget(new HttpTestTarget("localhost", port));
    }

    @TestTemplate
    @ExtendWith(PactVerificationInvocationContextProvider.class)
    void verify(PactVerificationContext context) { context.verifyInteraction(); }

    @State("sku 4711 has 5 units")
    void stockExists() { stockRepository.save(new Stock("4711", 5)); }
}
```

The pipeline gate that would have stopped A:

```groovy
stage('Publish contracts') {
  steps { sh 'pact-broker publish target/pacts --consumer-app-version "$GIT_COMMIT" --branch "$BRANCH_NAME"' }
}
stage('Can I deploy?') {
  steps {
    sh '''
      pact-broker can-i-deploy --pacticipant order-service --version "$GIT_COMMIT" \
        --to-environment production --retry-while-unknown 12 --retry-interval 10
    '''
  }
}
stage('Deploy') { steps { sh './ci/deploy.sh production' } }
stage('Record deployment') {
  steps { sh 'pact-broker record-deployment --pacticipant order-service --version "$GIT_COMMIT" --environment production' }
}
```

`can-i-deploy` asks the broker whether this version of `order-service` has a successful verification against the version of each provider currently recorded as deployed in `production`. New A's contract mentions `/v2/allocations`; the production version of B has never verified it; the answer is no, and the pipeline stops. The check is symmetrical: when B wants to deploy a version that removes something, the broker knows which deployed consumers still expect it. The `record-deployment` step is what keeps the broker's picture of each environment true; without it the check is meaningless. (Broker address and credentials come from `PACT_BROKER_BASE_URL` and `PACT_BROKER_TOKEN`.)

**4. Schema-level checks for breaking changes**, cheap and complementary: an OpenAPI diff in the provider's pull request that fails on removed or newly required elements; `buf breaking` for Protobuf; schema-registry compatibility modes for Avro or Protobuf events (C37). These catch a provider breaking its published contract even where no consumer has written a Pact.

**5. Release by flag.** The flag for the cross-service feature is owned by one team, turned on only when the three services' deployed versions satisfy the contracts, rolled out by percentage, and removed afterwards (O11).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Coordinated release train | Simple to explain; no compatibility work | Larger batches (O14), a shared calendar, rollback of all for a fault in one, and no protection during rolling deploys | Only as a temporary measure for a truly breaking migration |
| Additive changes plus tolerant readers | Any order, any mix, single-service rollback | Old fields and endpoints linger until contracted; discipline | Default |
| Consumer-driven contracts (Pact) | Verifies real consumer expectations against deployed provider versions; tells providers who uses what | Test maintenance; broker to run; provider states to set up; needs all consumers to participate | Internal services with known consumers |
| Provider schema compatibility checks | Cheap, no consumer effort, catches most breaking changes | Checks the specification, not behaviour, and does not know what consumers really use | Always; and the main tool for public APIs with unknown consumers |
| End-to-end tests in a shared environment | Exercises real integration | Slow, flaky, and tests latest-with-latest, not the combinations production will see | A thin smoke layer only |
| Explicit API versioning (v1 and v2 in parallel) | Allows incompatible change without coordination | Two implementations to run and retire | Changes that cannot be made additive (S37) |

### How the fix itself can fail

- **Contracts that test too little or too much.** A consumer contract with exact-value matching breaks on irrelevant provider changes; one that asserts nothing passes everything. Guardrail: match on type and shape for what the consumer really reads, and only that.
- **The broker's view of production is wrong** because a deploy path skips `record-deployment` (a manual hotfix, a rollback). Guardrail: record from the deployment system itself, including rollbacks; reconcile periodically against what is running.
- **Contracts do not cover semantics.** B accepts the request and returns 201 but now interprets `quantity` differently. Guardrail: semantic changes are new fields or new endpoints, never reinterpretations; a small set of post-deploy smoke checks.
- **Tolerance hides mistakes.** A misspelt field is silently ignored. Guardrail: tolerant in production paths, strict in the consumer's own tests and in a provider "lint" mode that logs unknown fields with a metric per client.
- **Flag turned on before all parts are deployed.** Guardrail: the flag's enablement checklist is automated: a script checks deployed versions (or `can-i-deploy` for the flagged contract) before allowing the change.
- **Expand without contract.** Old endpoints accumulate. Guardrail: usage metrics per endpoint and per consumer, deprecation dates, and the broker's knowledge of which consumers still reference them.

### Follow-ups

**1.** Four rules. *Providers evolve additively*: new endpoints, new optional request fields, new response fields; never remove, rename, change type or meaning, or tighten validation in place. *Readers are tolerant*: ignore unknown fields, handle unknown enum values, do not depend on field order or on the absence of fields. *Consumers do not assume*: a consumer may only depend on a capability that is deployed in the environment it is going to, which in practice means the new path is behind a flag or has a fallback until the provider is there. *Removal follows evidence*: an element is removed only when no deployed consumer version uses it, established from contracts and traffic, not from asking around. The same rules apply to events (producers add optional fields with defaults; consumers ignore unknown; no removal of fields a consumer reads) and to shared database schemas, which are a hidden interface and the worst kind. Together these give compatibility between adjacent versions in both directions, which is what makes order irrelevant.

**2.** New endpoint: the provider ships it first, dark. It can be exercised in production by synthetic calls. The consumer ships code that uses it behind a flag, retaining the old path; the flag is enabled progressively once the provider version is everywhere, including all regions. If there is no old path (a new feature), the consumer's flag simply stays off until then. New request field: first make sure the provider ignores unknown fields (that may itself be a provider release); then the provider adds the field as optional with a default that preserves old behaviour; then consumers start sending it; only later, if ever, does it become required, which is a breaking change handled by a new version. New response field: the provider adds it; consumers that are tolerant are unaffected; consumers that want it start reading it, treating absence as normal because during a rolling deploy or rollback of the provider it will sometimes be absent. In all cases the last step is cleanup of the old path and flag.

**3.** At three points. In the pull request: schema diff against the published contract (OpenAPI, Protobuf, Avro) to catch breaking provider changes; consumer contract tests against a mock, generating the pact; provider verification of all consumers' pacts, including those from consumer branches (pending pacts and work-in-progress pacts in Pact avoid blocking the provider on a consumer's unreleased expectation; verify feature names for your broker version). Before deploy: `can-i-deploy` for this version against the versions recorded in the target environment, for both consumers and providers. After deploy: record the deployment, and run a few synthetic checks. What I would not rely on is a shared integration environment as the gate, because it validates the newest versions together, while production will run old-with-new. Spring Cloud Contract is an alternative in Spring-centric estates, with contracts typically owned by the provider and stubs published for consumers; the essential property in either tool is checking against deployed versions rather than against "latest".

**4.** Flags separate three things that the release plan had fused: deploying code, having all the parts present, and turning the behaviour on. Each service deploys its part whenever its pipeline runs; the code is inert. When every part is present, one flag (or one flag per service, enabled provider-side first) turns the feature on gradually. This removes ordering at deploy time and gives a rollback that does not touch deployments. Constraints: the flag-off path must remain correct while the flag-on path has been writing data (O12); the flag needs a single owner across the three services; it is a release flag and must be removed (O11); and the flag is not a substitute for compatibility, because the code still deploys in arbitrary order and must not break merely by being present. Flags can also drive consumer-side capability checks ("use v2 if enabled, else v1"), which is safer than probing the provider and falling back on 404, since a 404 can have other causes.

**5.** When the change cannot be expressed as coexisting old and new. Examples: a security fix that must disable an old protocol or cipher everywhere at once; a change to a shared cryptographic key or token format without a dual-validation period; a legal deadline that requires behaviour to switch at an instant for all parties; a wire-protocol change in something that has no versioning or negotiation; a shared database schema change where one side cannot be made tolerant; a third party that cuts over at a fixed time. Even then, the technique is usually to reduce the coordinated part to a switch: deploy everything able to do both, then flip together. If truly unavoidable, treat it as a planned migration with a rehearsal, a short window, explicit go/no-go checks and a tested fallback. And keep a count: if the same set of services needs coordinated releases repeatedly, the boundary between them is in the wrong place. They share a data model or a transaction, and merging them, or moving the shared concept into one owner, will cost less than a permanent train.

### What a weak answer misses

- Ordering does not survive rolling deploys, rollbacks or multi-region rollouts; compatibility between adjacent versions in both directions is the only durable answer.
- The scenario has two separate causes: a consumer depending on an undeployed capability, and a provider that is a strict reader.
- Contract tests are only useful as a gate when checked against the versions deployed in the target environment (`can-i-deploy`), and when deployments are recorded reliably.
- Shared integration environments test the newest versions together, which is the one combination that does not fail.
- Repeated coordinated releases are a signal about service boundaries, not a scheduling problem.

Related: O10 (shared state between versions), O11 (release flags), O12 (N−1 compatibility), O13 (expand–contract for schemas), O14 (batch size), S37 (API versioning), C37 (event schema evolution), D40 (online schema change mechanics).

---

## O16 — The quality gate that nobody can pass

### The 60-second answer

The gate failed because it measured the state of a ten-year-old codebase and applied the verdict to each small change. Overall coverage of 80% from a base of 22% cannot be reached by any single merge, so the gate was red for everyone, regardless of the quality of their change. A control that is always red carries no information, so people route around it, and after the first blanket exemption it has no authority. The design that works is SonarQube's "Clean as You Code": gate only on new code, meaning the lines added or changed in this pull request or since a defined baseline, and hold that to a strict standard. A developer can always meet a condition on code they are writing now. The legacy debt is handled separately: by risk rather than by count, and by the fact that code which is touched gets cleaned as it is touched. I would keep the gate to four or five conditions that I can defend in one sentence each, define "new code" explicitly for each branching model, make exemptions individual, justified, visible and expiring, and roll out to the 200 repositories in two phases, reporting first and blocking second, with a noise review before the switch. Getting the gate back after it was discredited is as much a trust problem as a configuration problem.

### Mechanism from first principles

**Why the old gate was unsatisfiable.** Coverage is a ratio over the whole codebase. Suppose 1,000,000 coverable lines, 220,000 covered (22%). To reach 80% someone must cover 580,000 more lines. A pull request adding 200 fully tested lines moves overall coverage from 22.00% to 22.016%. The gate's verdict is therefore independent of the change: it is a constant. The same holds for "zero critical issues" on a base that already contains thousands of them.

The backlog cannot be burned down either. At an optimistic ten minutes per issue, 400,000 issues are 4,000,000 minutes, about 66,700 hours, or roughly 32 engineer-years, spent editing code that has run in production for years, most of it rarely changed, with a real risk of regression per edit.

**What a gate is for.** A merge gate is a control on a decision: "should this change go in?". It works only if (a) its result depends on the change, (b) the author can make it pass by improving the change, and (c) failures are nearly always real. The original gate failed (a) and (b), and with 400,000 untuned findings probably (c) too.

**New code.** SonarQube tracks, per line, whether it belongs to the "new code period", using source-control blame information and issue tracking across analyses. Conditions on new-code metrics (new issues, coverage on new lines, duplication in new lines, hotspots reviewed in new code) apply only there. How new code is defined depends on context:

```
 pull request analysis :  new code = lines changed relative to the target branch   (always)
 branch analysis       :  new code = per the project's New Code definition:
                            - previous version      (since the last sonar.projectVersion change)
                            - number of days        (rolling window, e.g. 30)
                            - specific analysis     (a fixed past analysis as baseline)
                            - reference branch      (everything that differs from, e.g., main)
```

**Why this also pays down debt.** Changes are not uniformly distributed: a small share of files receives most modifications. Code that is modified counts as new code and must meet the standard. If 10% of the codebase is rewritten or added each year at 80% coverage, overall coverage after one year is 0.9 × 22% + 0.1 × 80% = 27.8%, after three years about 38%, without any dedicated project, and the improvement is concentrated in the files that change, which is where defects are introduced. Files nobody touches stay as they are, which is acceptable: stable code that works is not where the risk is.

**The built-in gate.** The default "Sonar way" gate in current SonarQube Server versions has four conditions, all on new code: no new issues are introduced; all new security hotspots are reviewed; new-code coverage is at least 80%; duplication in new code is at most 3%. Older versions expressed the first condition as reliability, security and maintainability ratings of A on new code. Check the wording for your version. Note the edition constraint: analysing branches and decorating pull requests requires Developer Edition or above; the free Community Build analyses a single branch, which limits you to a post-merge gate.

### Diagnosis

Evidence to gather before redesigning:

1. **Gate outcomes.** What fraction of analyses failed, and on which condition? If it is 100% on the same overall conditions, the diagnosis above is confirmed. The project status endpoint returns the conditions and their actual values:

```bash
curl -su "$SONAR_TOKEN:" "$SONAR_URL/api/qualitygates/project_status?projectKey=orders" | jq '.projectStatus.conditions'
# [{"status":"ERROR","metricKey":"coverage","comparator":"LT","errorThreshold":"80","actualValue":"22.1"}, ...]
```

2. **Current configuration.** Which gate each project uses, each project's New Code definition, and whether analysis runs on pull requests at all (edition, and whether the CI passes pull-request parameters).

3. **Rule noise.** Distribution of the 400,000 issues by rule. Typically a handful of rules account for most of the volume. For the top twenty, sample ten findings each and classify: real and worth fixing, real but trivial, wrong. Rules that are mostly noise in this codebase are removed from the quality profile before anything is enforced.

```bash
curl -su "$SONAR_TOKEN:" "$SONAR_URL/api/issues/search?componentKeys=orders&facets=rules&ps=1" \
  | jq '.facets[] | select(.property=="rules") | .values[:20]'
```

4. **Where change happens.** Churn per file over the last year, to target the legacy work:

```bash
git log --since='12 months ago' --name-only --pretty=format: -- '*.java' \
  | grep -v '^$' | sort | uniq -c | sort -rn | head -50
```

5. **What a strict new-code gate would have done.** Replay: analyse the last 50 merged pull requests in a few representative repositories with the proposed gate, and record how many would fail and why. A failure rate above roughly 20–30% in the replay says the conditions or rules need tuning, or that teams need tooling (coverage reports in the pipeline) before enforcement.

6. **Why people bypassed.** Interview a few teams. The usual answers (cannot pass, too slow, findings are wrong, coverage not reported for our module type) each need a different fix.

### Fix

**The gate.** Start from the built-in new-code gate and resist additions.

| Condition (on new code) | Why it is defensible |
|---|---|
| No new issues (or ratings A for reliability, security, maintainability) | You are not adding to the backlog; issues in changed lines are yours |
| All new security hotspots reviewed | Security-sensitive code gets a human decision (O19) |
| Coverage on new code ≥ 80% | New logic is exercised; achievable by the author. A floor, not proof of test quality (O17) |
| Duplication on new lines ≤ 3% | Copy-paste is the cheapest debt to stop at the door |

Not in the gate: overall coverage, overall issue counts, technical-debt minutes, anything a single change cannot move. Those appear on dashboards as trends.

Creating it through the Web API so it is reproducible (each server documents its API at `/web_api`; verify parameter names and metric keys there for your version):

```bash
auth=(-su "$SONAR_TOKEN:")
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/create"           -d name='Org new-code gate'
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/create_condition" -d gateName='Org new-code gate' \
     -d metric=new_violations                -d op=GT -d error=0
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/create_condition" -d gateName='Org new-code gate' \
     -d metric=new_coverage                  -d op=LT -d error=80
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/create_condition" -d gateName='Org new-code gate' \
     -d metric=new_duplicated_lines_density  -d op=GT -d error=3
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/create_condition" -d gateName='Org new-code gate' \
     -d metric=new_security_hotspots_reviewed -d op=LT -d error=100
curl "${auth[@]}" -X POST "$SONAR_URL/api/qualitygates/set_as_default"   -d name='Org new-code gate'

# New Code definition per project
curl "${auth[@]}" -X POST "$SONAR_URL/api/new_code_periods/set" -d project=orders -d type=PREVIOUS_VERSION
curl "${auth[@]}" -X POST "$SONAR_URL/api/new_code_periods/set" -d project=orders -d branch=release-4.2 \
     -d type=REFERENCE_BRANCH -d value=main
```

**Project configuration.**

```properties
# sonar-project.properties
sonar.projectKey=orders
sonar.projectVersion=4.3.0                      # drives "previous version" new-code period
sonar.sources=src/main/java
sonar.tests=src/test/java
sonar.java.binaries=build/classes/java/main
sonar.coverage.jacoco.xmlReportPaths=build/reports/jacoco/test/jacocoTestReport.xml
# exclusions are reviewed like code (see O17); keep them narrow
sonar.exclusions=**/generated/**
sonar.coverage.exclusions=**/*Config.java,**/dto/**
```

**Pipeline, phase 1 (report) and phase 2 (block).**

```groovy
stage('Analysis') {
  steps { withSonarQubeEnv('sonar-prod') { sh './gradlew test jacocoTestReport sonar' } }
}
stage('Quality gate') {
  steps {
    timeout(time: 10, unit: 'MINUTES') {
      script {
        def qg = waitForQualityGate()             // needs the SonarQube -> Jenkins webhook
        if (qg.status != 'OK') {
          if (env.GATE_MODE == 'block') { error "Quality gate: ${qg.status}" }
          else { unstable "Quality gate would fail: ${qg.status} (reporting phase)" }
        }
      }
    }
  }
}
```

In pull requests the decoration (status check plus inline comments) is the developer-facing result; the check becomes "required" in branch protection at phase 2.

**Legacy debt.** Three tracks. Security: triage existing vulnerabilities and hotspots across the estate by exposure, with deadlines (O19, O20); this is the only part of the backlog with an unconditional obligation. Hotspots of change: for the 50 most-changed, most-complex files, fund refactoring and tests as planned work, because that is where future defects will come from. Everything else: leave it, and let touched code be cleaned as it is touched.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Gate on overall metrics | Expresses the desired end state | Unsatisfiable on legacy code; verdict independent of the change; leads to exemptions | Greenfield projects only, and even there new-code conditions suffice |
| Gate on new code only | Achievable by every author; strict; stops the backlog growing | Legacy problems remain until touched; needs a correct new-code definition | Default |
| New-code gate plus a ratchet on overall metrics ("must not get worse") | Prevents regression in overall numbers | Fails changes for unrelated reasons (deleting well-tested code lowers the ratio) | Occasionally, as a dashboard alert rather than a gate |
| Lower thresholds to what passes today (for example 20% coverage) | Green builds | Enshrines the current state; no pressure to improve | Never as the target; acceptable as a time-boxed step for a team with no test infrastructure |
| Many conditions (complexity, comment density, debt ratio) | Looks thorough | Each extra condition adds false failures and argument; the gate loses authority | Avoid |
| Block at pull request | Fast feedback where the fix is cheapest | Requires Developer Edition or above; must be fast (O18) | Preferred |
| Block after merge on main | Works with a single-branch edition | Breaks main for everyone; fix is after the fact | When branch analysis is unavailable |

### How the fix itself can fail

- **The new-code definition is wrong and the gate is silently empty.** With "previous version" and a `sonar.projectVersion` that changes on every build, the new-code period is always nearly empty and everything passes. With a version that never changes, new code grows to years and the gate becomes unsatisfiable again. Guardrail: set the definition deliberately per branching model, and monitor the size of the new-code period per project.
- **Small-change effects.** A two-line fix with one uncovered line fails coverage at 50%. SonarQube has a setting to ignore coverage and duplication conditions on small changes (fewer than 20 new lines); know whether it is on. Guardrail: keep it on, and rely on review for tiny changes.
- **Refactoring is punished.** Moving or reformatting legacy code makes it "new", and the author inherits its issues and missing tests. This is intended in principle but painful in bulk. Guardrail: do mechanical moves and reformatting in dedicated pull requests with a documented, time-limited exemption.
- **Gaming.** Exclusions, assertion-free tests, `// NOSONAR`, bulk "won't fix". Guardrail: exclusions and suppressions visible in code review, reported centrally, and audited (O17, O19, O21).
- **Noise destroys trust again.** A rule with many false positives blocks merges. Guardrail: a fast channel to report a bad rule, an owner for the quality profile, and a commitment to respond within days.
- **Gate result never arrives.** `waitForQualityGate` waits for a webhook; if the webhook is misconfigured the stage times out. Guardrail: timeout plus an alert; alternatively the scanner-side `sonar.qualitygate.wait=true`.

### Follow-ups

**1.** "Clean as You Code" means the standard applies to code that is added or changed, and the team's responsibility is to keep new code clean, on the reasoning that this is the code being worked on now, by someone who understands it, and that over time changed code replaces old code where it matters. New code must be defined so the tool can compute it. For pull requests it is always the difference from the target branch. For branches, the options are: *previous version* (everything since the project's version last changed: suited to products with real version numbers and releases every few weeks); *number of days* (a rolling window, for example 30: suited to continuous delivery without meaningful versions; recent versions bound the value, verify the allowed range); *specific analysis* (a fixed baseline, useful when adopting the tool: "everything after the day we started"); and *reference branch* (new code is whatever differs from a named branch: suited to long-lived feature or release branches compared with main). The choice should follow the branching model: trunk-based teams rely mainly on pull-request analysis plus days or version on main; teams with release branches set a reference branch.

**2.** Few, on new code, each one actionable by the author and rarely wrong: no new issues (or A ratings on reliability, security and maintainability), all new security hotspots reviewed, coverage on new code at a threshold the organisation believes in (80% is the built-in value), and duplication on new lines at most 3%. I would add at most one organisation-specific condition if there is a clear case, for example zero new blocker-severity issues if the "no new issues" condition is initially too strict for the rule set. I would not add overall coverage, overall issue counts, complexity thresholds or debt ratios; they either cannot be moved by one change or are poor proxies. Test quality beyond coverage (mutation score on critical modules) is better handled as a separate check for the modules that warrant it (O17). The gate should be the same across the organisation by default; variation should be an explicit, recorded decision.

**3.** Stop it growing, then treat what exists by risk. The new-code gate stops growth on day one. For the existing 400,000 issues: first reduce the number by fixing the rule set (deactivate rules that are noise for this codebase; the count often drops by a large fraction with no code change). Then split. Security findings in reachable, exposed code get triage and deadlines regardless of age. Bugs of high severity in frequently changed files get fixed as planned work. For maintainability issues, do not burn down by count: rank files by change frequency multiplied by complexity or issue density, and invest in the top few dozen, with tests first. The rest is left until it is touched, at which point it becomes new code. Report progress as trend in the hot files and as new-code compliance, not as a total, since a falling total can be achieved by bulk-closing issues (O21).

**4.** Exemptions will be needed (generated code, a vendor module, an emergency fix, a large mechanical refactor), so design them. Each is specific (this project, this rule or path, this pull request), has a named requester and approver who is not the requester, a written reason, and an expiry date after which it lapses automatically. They live in a reviewable place: a file in the repository or a central registry, plus the tool's own records (issue status changes with comments). They are visible: a dashboard of active exemptions by team, and a monthly review of those renewed more than once. Overriding the gate for a release is a special case with the same record and a follow-up ticket. What must not exist is the thing that killed the first gate: an unbounded exemption for a whole team with no end date. If many teams need the same exemption, the gate or a rule is wrong and should be changed for everyone.

**5.** As a product rollout, in stages. Preparation: one organisation-wide gate and quality profile, set as the default; project creation and configuration automated (pipeline template or shared library step that passes the right parameters, pull-request decoration, coverage report paths), so onboarding a repository is a one-line change. Pilot with five to ten repositories of different kinds; replay recent pull requests; tune rules. Phase 1, reporting: all 200 repositories analyse every pull request and show the result as a non-blocking check for four to six weeks; publish the would-fail rate per repository and fix systematic causes (missing coverage import, noisy rules, slow analysis, O18). Phase 2, blocking: make the check required, in waves, starting with teams whose would-fail rate is already low; announce dates in advance. Throughout: IDE linting in connected mode so developers see findings before pushing, a support channel with fast response, and published metrics on gate pass rate, time added to pipelines, and exemptions. Success is not "200 repositories enabled"; it is that the gate is still required a year later.

### What a weak answer misses

- Why the original gate failed: its verdict was independent of the change, so it carried no information and could not be satisfied by the author.
- "New code" has to be defined per branching model, and a wrong definition makes the gate either empty or unsatisfiable without anyone noticing.
- Paying down 400,000 issues by count is neither affordable nor safe; risk and change frequency decide what gets fixed.
- Exemptions need an owner, a reason and an expiry; the blanket exemption is what disabled the gate.
- Edition constraints: pull-request analysis and decoration are not available in the free build, which changes where the gate can sit.

Related: O17 (what coverage means), O18 (keeping the gate fast), O19 (security triage), O21 (measuring and governing quality), O03 (trust in automated signals), O14 (automated controls as evidence).

---

## O17 — Eighty per cent coverage, and the bug was in the covered code

### The 60-second answer

Coverage measures execution, not verification. A line counts as covered if some test caused it to run; whether any test would notice if that line were wrong is a different question, and coverage is silent on it. So coverage is reliable in one direction only: uncovered code is definitely untested, covered code may or may not be tested. This team has 80% of the first property and, with 30% of tests asserting nothing, far less of the second; the figure is further inflated by trivially covered generated code and by excluding the hardest module from the denominator. I would keep coverage but demote it: a floor on new code that catches the absence of tests, never a target to be celebrated. For the property we actually care about (do the tests detect faults?) I would add mutation testing, applied where it pays: critical modules and changed code only, because it is expensive. Exclusions become reviewable code with owners and reasons. And I would report outcome measures next to the proxies: escaped defects, change failure rate, and whether bug fixes arrive with a test that failed before the fix. Finally I would say plainly to the team's management that the 80% number was met because it was a target, and that is how targets behave.

### Mechanism from first principles

**How coverage is measured.** JaCoCo, the usual Java tool, instruments bytecode. It inserts probes, each a slot in a per-class `boolean[]`, at points that let it reconstruct which instructions ran; a probe is set to true when control passes it. After the test run the array is dumped and mapped back to source lines using debug information. Three consequences follow directly:

- A line is "covered" if any of its instructions executed. Nothing records whether a result was checked.
- Branch coverage counts outcomes of conditional jumps in bytecode (`if`, `switch`, and the short-circuit parts of `&&` and `||`), not combinations of conditions and not paths.
- The denominator is whatever classes are included. Excluding a class removes its lines from both numerator and denominator.

**A worked example.**

```java
int deliveryFee(int amountMinor, boolean premium) {
    if (amountMinor > 100_000 || premium) return 0;     // free delivery above 1,000.00 or for premium
    return amountMinor / 100;                           // BUG: should be 1%, capped at 500
}

@Test void runsDeliveryFee() {                          // no assertions
    service.deliveryFee(200_000, false);
    service.deliveryFee(50_000, false);
}
```

Line coverage: 2 of 2 lines, 100%. Branch coverage: the condition compiles to two conditional jumps with two outcomes each, four branches; the test exercises "first true", "first false" and "second false", so 3 of 4, 75%. The test can never fail unless the method throws. The missing cap, a wrong operator, an off-by-one at the boundary: none would be detected. This is the incident in the scenario.

**What inflates the number.** Suppose 100,000 lines, of which 25,000 are data-transfer objects (DTOs), generated mappers and configuration that get executed incidentally by any integration test, and 10,000 are the hardest module, excluded. Reported coverage is computed over 90,000 lines. If the 25,000 trivial lines are 95% covered (23,750), then to report 80% (72,000 of 90,000) the remaining 65,000 lines of real logic need only 48,250 covered, which is 74%. Put the excluded module back at 0% and overall coverage of real logic is 48,250 / 75,000 = 64%. And of that, with 30% of tests asserting nothing, an unknown part is executed but unverified.

**What mutation testing measures.** A mutation tool makes a small change to the code (a *mutant*), runs the tests, and records whether any test fails. If one does, the mutant is *killed*; if all pass, it *survived*, meaning the tests cannot tell correct code from that incorrect variant. PIT (pitest) mutates bytecode in memory, so there is no recompilation. Its default mutators include changing conditional boundaries (`>` to `>=`), negating conditionals, replacing arithmetic operators, removing calls to void methods, and replacing return values (zero, empty, null, true/false).

Applied to the example: replace `/` with `*`: survives. Replace the return with `0`: survives. Negate the condition: survives. Change `>` to `>=`: survives. Mutation score 0 of 4, against line coverage of 100%. An assertion-free test kills only mutants that cause an exception.

```
 line coverage   :  did the test RUN this line?                      (necessary)
 branch coverage :  did the tests take BOTH outcomes of each jump?   (necessary, stronger)
 mutation score  :  would a test FAIL if this line were wrong?       (what we want; costly)
```

**Why it is expensive, with numbers.** The naive cost is (number of mutants) × (time of the test suite). PIT cuts that by first recording which tests cover which lines, then running, for each mutant, only the tests that cover the mutated line, fastest first, stopping at the first failure. For a module of 20,000 lines producing about 6,000 mutants, with on average 0.4 s of covering tests per mutant: 6,000 × 0.4 s = 2,400 s = 40 minutes on one thread, about 10 minutes on four. For a pull request touching 150 lines (about 45 mutants) it is roughly 18 s of mutant runs plus one normal test run for the coverage pass. Surviving mutants cost most, because every covering test must run before the tool concludes that none fails, so the worse the tests, the slower the run. That arithmetic is why mutation testing is scoped rather than applied to everything.

### Diagnosis

1. **Tests without assertions.** SonarQube's Java rule S2699 ("Tests should include assertions") reports them; count and list by module. It recognises common assertion libraries and can be configured for custom assertion helpers, so check a sample for false positives before quoting the 30%.

2. **What is excluded, and since when.** Collect every exclusion mechanism: `sonar.exclusions`, `sonar.coverage.exclusions`, `sonar.test.exclusions`, JaCoCo `excludes`, project-level settings made in the SonarQube UI (not visible in the repository), `// NOSONAR` comments, and `@Generated` annotations added by hand.

```bash
grep -rnE 'sonar\.(coverage\.)?exclusions|<exclude>|excludes\s*=' --include='*.properties' --include='pom.xml' \
     --include='*.gradle*' .
git log -p -S'sonar.coverage.exclusions' -- sonar-project.properties build.gradle pom.xml   # who added what, when, why
```

3. **Recompute honestly.** Run JaCoCo with no exclusions other than truly generated code and report coverage per package, not as one figure. The hardest module at 0% next to DTO packages at 98% tells the story without commentary.

4. **Run mutation testing on the module from the incident.** The summary PIT prints is the evidence:

```
>> Line Coverage (for mutated classes only): 412/480 (86%)
>> Generated 356 mutations Killed 187 (53%)
>> Mutations with no coverage 41. Test strength 59%
```

   High line coverage with a low mutation score means the code is executed but unverified. The HTML report lists surviving mutants per line; the faulty method from the incident will show its mutants as survived.

5. **Outcome data.** For the last 20 production defects: was the faulty code covered? Did the fix include a test that fails without the fix? This connects the metric to results and is hard to argue with.

### Fix

**Immediate.** Write the missing test for the incident's method (assert the behaviour, including the boundary), and remove the exclusion of the hardest module from analysis so its real state is visible, without yet gating on it. Turn on the assertion rule as a blocking condition for new test code.

**Coverage as a floor on new code.** In the quality gate: coverage on new code ≥ 80% (O16). Locally, JaCoCo can enforce a branch floor so a build fails before analysis:

```xml
<plugin>
  <groupId>org.jacoco</groupId>
  <artifactId>jacoco-maven-plugin</artifactId>
  <version>${jacoco.version}</version>
  <executions>
    <execution><goals><goal>prepare-agent</goal></goals></execution>
    <execution><id>report</id><phase>verify</phase><goals><goal>report</goal></goals></execution>
    <execution>
      <id>check</id><phase>verify</phase><goals><goal>check</goal></goals>
      <configuration>
        <rules>
          <rule>
            <element>BUNDLE</element>
            <limits>
              <limit><counter>BRANCH</counter><value>COVEREDRATIO</value><minimum>0.70</minimum></limit>
            </limits>
          </rule>
        </rules>
      </configuration>
    </execution>
  </executions>
</plugin>
```

**Generated code handled by mechanism, not by path patterns.** JaCoCo filters classes and methods carrying an annotation whose simple name contains `Generated` (with class or runtime retention; check the JaCoCo version notes). For Lombok:

```properties
# lombok.config
lombok.addLombokGeneratedAnnotation = true
```

That removes generated accessors from the denominator without anyone writing a wildcard exclusion that later hides real code.

**Mutation testing, scoped.** Full run on critical modules nightly, with history so unchanged code is not re-analysed; changed-code run on pull requests.

```xml
<plugin>
  <groupId>org.pitest</groupId>
  <artifactId>pitest-maven</artifactId>
  <version>${pitest.version}</version>
  <dependencies>
    <dependency>                                 <!-- JUnit 5 support -->
      <groupId>org.pitest</groupId>
      <artifactId>pitest-junit5-plugin</artifactId>
      <version>${pitest.junit5.version}</version>
    </dependency>
  </dependencies>
  <configuration>
    <targetClasses>
      <param>com.example.pricing.*</param>
      <param>com.example.ledger.*</param>
    </targetClasses>
    <targetTests><param>com.example.*Test</param></targetTests>
    <threads>4</threads>
    <withHistory>true</withHistory>              <!-- incremental analysis between runs -->
    <timestampedReports>false</timestampedReports>
    <mutationThreshold>70</mutationThreshold>    <!-- fail below 70% killed; ratchet upwards -->
  </configuration>
</plugin>
```

```groovy
stage('Mutation tests (changed code)') {
  when { changeRequest() }
  steps {
    // requires an <scm> section in the POM; verify goal parameters for your pitest version
    sh '''
      git fetch origin "$CHANGE_TARGET"
      ./mvnw -B test-compile org.pitest:pitest-maven:scmMutationCoverage \
        -DoriginBranch="origin/$CHANGE_TARGET" -DdestinationBranch=HEAD -DmutationThreshold=75
    '''
  }
}
stage('Mutation tests (critical modules, nightly)') {
  when { triggeredBy 'TimerTrigger' }
  steps { sh './mvnw -B -pl pricing,ledger test-compile org.pitest:pitest-maven:mutationCoverage' }
}
```

`withHistory` keeps its history in a temporary directory, which does not survive ephemeral agents; on those, set `historyInputFile` and `historyOutputFile` to a path restored from and saved to a build cache.

**Exclusions as governed configuration.**

```properties
# sonar-project.properties -- every exclusion needs a reason and an owner; reviewed via CODEOWNERS
# generated OpenAPI clients (owner: platform; regenerated on each build)
sonar.exclusions=**/build/generated/**
# pure data carriers without logic (owner: team-orders). No *Service, *Handler, *Calculator may be listed.
sonar.coverage.exclusions=**/dto/**/*.java,**/*Config.java
```

Project-level exclusions set in the SonarQube UI are disabled or audited, because they bypass review.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Line coverage threshold | Cheap; detects code with no tests at all | Says nothing about verification; easily met by assertion-free tests | As a floor on new code |
| Branch coverage threshold | Forces both outcomes of decisions to be exercised | Still execution only; awkward on generated and defensive code | Alongside line coverage for logic-heavy modules |
| Mutation testing on everything | Direct measure of fault detection | Minutes to hours; equivalent mutants create noise; needs fast, deterministic tests | Small libraries; otherwise no |
| Mutation testing on critical modules, nightly, with history | Strong signal where a defect is expensive | Feedback next day; someone must own the trend | Pricing, ledger, authorisation, parsers |
| Mutation testing on changed code in pull requests | Feedback while the author is there; cost proportional to change | Pipeline time; flaky tests cause false survivors or kills | Critical modules once the suite is stable |
| Assertion and test-smell rules in static analysis | Catches the crudest gaming for free | Satisfied by a meaningless `assertNotNull` | Always on, as a minimum |
| Review of tests by people | Judges whether the test checks what matters | Reviewer time and skill | Always; the tools support it, they do not replace it |

### How the fix itself can fail

- **Mutation score becomes the new target.** Teams add assertions that pin implementation details to kill mutants, producing brittle tests. Guardrail: use the score as a diagnostic on critical modules and in review of surviving mutants, with a modest threshold, not as a ranked metric.
- **Equivalent mutants.** Some mutations do not change observable behaviour and can never be killed, so 100% is unreachable. Guardrail: thresholds well below 100%; do not ask for justification of every survivor.
- **Pipeline cost creeps.** Mutation runs grow with the code. Guardrail: scope to changed code and named packages; time budget with an alert (O02).
- **Flaky or slow tests corrupt the result.** A test that fails randomly kills mutants it does not detect; time-outs are counted as kills. Guardrail: fix flakiness first (O03); exclude integration tests from mutation runs.
- **Removing exclusions drops the headline figure**, and the team is blamed for a number that was never true. Guardrail: announce the re-baselining in advance and present it as a correction to the measurement.
- **`@Generated` used on hand-written code** to hide it. Guardrail: a static check that forbids the annotation outside generated source directories.

### Follow-ups

**1.** Line coverage tells you which lines executed during tests; its reliable use is negative: a line never executed has certainly not been tested. Branch coverage tells you whether both outcomes of each conditional jump were taken, which catches the untested `else` and the missing boundary case that line coverage hides when both outcomes share a line. Neither tells you whether results were asserted, whether the right inputs were chosen (boundaries, invalid values, combinations), whether all paths through several decisions were exercised (branch coverage is not path coverage, and it is not condition-combination coverage), whether concurrency, time-outs and failure handling behave, or whether requirements were implemented at all: code that was never written has no lines to be uncovered. Coverage also says nothing about integration: a mocked dependency contributes full coverage of the caller regardless of whether the real dependency behaves as the mock does. So high coverage is weak evidence of quality, and low coverage is strong evidence of risk.

**2.** Mutation testing asks, for each small artificial fault, whether the test suite notices. The tool generates mutants by applying operators to the code, runs the relevant tests against each, and reports killed, survived and not-covered mutants; the mutation score is killed over total, and "test strength" is killed over covered mutants. It directly measures the property coverage only hints at. The cost is compute and attention. Compute: mutants × covering-test time, mitigated by coverage-based test selection, early exit, threading, incremental history and restricting to changed code, as in the arithmetic above. Attention: surviving mutants need a person to decide whether a test is missing or the mutant is equivalent or unimportant, and a long list is ignored. It also needs deterministic, reasonably fast unit tests; on a suite dominated by slow integration tests it is impractical. So: critical modules and changed lines, not the whole monorepo.

**3.** Treat exclusions as code with an owner. They live in the repository, not in the tool's UI, so they appear in diffs. Each has a comment giving the reason and owner. Changes to the files that define them require review by a designated group (CODEOWNERS). Only categories with a stated justification are allowed: generated code (preferably handled by annotation or by generated-source directories rather than patterns), third-party code, and pure data carriers; anything containing branching logic is not excludable from coverage, and nothing is excluded from analysis because it is "too hard". A periodic report lists all exclusions across repositories, their age and the lines they hide, and flags new ones. In the scenario the excluded "hardest module" is the one most in need of tests; the governance would have asked for a plan (characterisation tests, then refactoring) instead of accepting the exclusion.

**4.** Goodhart's law: when a measure becomes a target, it ceases to be a good measure. Coverage correlated with careful testing while nobody was optimising it. Once 80% became a gate with consequences, the cheapest ways of producing the number were selected: tests that execute without asserting, coverage of trivial code, and removal of difficult code from the denominator. None of this required bad faith; people met the stated requirement under time pressure. The number then stops carrying information about what it used to indicate, and worse, it produces false assurance. The response is not a cleverer single metric, which will be gamed in turn, but: use proxies as floors and diagnostics rather than goals, pair each proxy with an outcome measure that is hard to game, make gaming visible (exclusion and suppression reports), keep the number out of individual and team performance evaluation (O21), and keep human review of tests in the loop.

**5.** A small set, read together. Outcomes: escaped defects (production defects per release or per change, and the share found in code that was "covered"), change failure rate, and for each bug fix whether it included a test that fails without the fix. Test-suite effectiveness: mutation score and its trend on critical modules; coverage on new code; number of assertion-free tests (should be zero in new code). Test-suite health: flake rate (O03), suite duration, and the proportion of tests at each level. Hygiene: count and scope of exclusions and suppressions, and changes to them. I would report these per team as trends for the team's own use, not as a league table, and review them alongside incident reviews so that the link between a weak signal and a real defect stays visible.

### What a weak answer misses

- Coverage is one-directional evidence: uncovered means untested, covered does not mean tested.
- The denominator matters as much as the numerator: generated code and exclusions move the figure without any change in testing.
- Mutation testing measures fault detection but its cost scales with mutants times test time; it must be scoped to critical and changed code and needs a stable suite.
- The 80% was met because it was a target; replacing it with a single different target reproduces the problem.
- Exclusions made in the tool's UI bypass code review; they need to be in the repository with owners.

Related: O03 (flaky tests), O16 (new-code gate), O19 (bulk dismissal as the same pattern), O21 (measurement and gaming), O02 (pipeline time budget), O14 (change failure rate).

---

## O18 — The quality gate adds twenty-five minutes to every pull request

### The 60-second answer

A mandatory check that costs 25 minutes will be bypassed, so speed is a precondition of enforcement, not a refinement. First I would find out where the 25 minutes go, because there are two separate systems: the scanner, which runs in CI and does the parsing and rule execution, and the server's Compute Engine, which processes the uploaded report as a background task. Sixty analyses queued behind one worker is a server-side queueing problem; a long sensor run is a scanner-side scope problem; the fixes are different. On the scanner side: analyse a pull request as a pull request so only changed files are fully analysed, reuse the build's compiled classes, exclude what is not source, and split the monorepo into per-module projects so only affected modules are scanned. On the server side: more Compute Engine workers (an Enterprise Edition feature), enough heap and database capacity, and fewer pointless tasks by cancelling superseded runs. In the pipeline: run analysis in parallel with tests rather than in series, and enforce the result as a required status check at merge instead of holding an executor. And move feedback earlier with IDE analysis in connected mode. Then set a budget, for example gate result within five minutes at the 95th percentile, and alert on it.

### Mechanism from first principles

**The two halves of an analysis.**

```
 CI agent                                                   SonarQube server
 ---------                                                  ----------------
 scanner starts, loads plugins and quality profile
 indexes files, reads SCM data (blame, changed lines)
 sensors run per language: parse, build semantic model,
   execute rules, import coverage and test reports
 copy-paste detection
 builds report, zips, uploads  ------------------------->   task queued (PENDING)
                                                            Compute Engine worker picks it up (IN_PROGRESS)
 (optionally polls: sonar.qualitygate.wait)                 computes measures, tracks issues against history,
                                                            evaluates the quality gate, persists to the
                                                            database, indexes into the search engine
                                           <-------------   webhook / pull-request decoration (SUCCESS)
```

Scanner time is roughly proportional to the amount of code analysed and is paid on the CI agent. Server time is the queue wait plus the task's execution, and is paid on a shared resource.

**The queue.** With one worker, tasks are processed one at a time. Suppose (to be measured, see Diagnosis) the report for this monorepo takes 4 minutes to process. Sixty queued tasks mean the last one waits 60 × 4 = 240 minutes. More generally, if pull-request pushes arrive at λ per hour and one worker completes μ = 15 per hour, any peak with λ > 15 grows the queue by λ − 15 per hour; at 30 pushes per hour the queue gains 15 tasks an hour, and reaches 60 after four hours of peak. Waiting time is then dominated by the queue, not by the work. Adding capacity so that μ exceeds peak λ makes the queue disappear; shaving 10% off task time does not.

**Why a pull request should cost less than a full analysis.** A pull request changes perhaps 20 files out of tens of thousands. Issues are only reported on changed code. Several analysers exploit that: the Java analyser, by default, optimises the analysis of unchanged files in pull requests (controlled by `sonar.java.skipUnchanged`), using a cache stored on the server from the target branch's last analysis. Whether this is effective depends on the analysis being recognised as a pull-request analysis, on the target branch having been analysed, and on the source-control data being available. A shallow clone removes the history the scanner needs to identify changed lines and compute blame, which both degrades results and can defeat the optimisation.

**Why the wait is costly in the pipeline.** If the pipeline runs build, then tests, then analysis, then waits for the gate, the analysis time adds to the critical path. If analysis runs beside the tests, only the excess over the test time is added. And if the pipeline waits for the gate while holding an agent, 60 queued analyses hold 60 agents doing nothing (O06, O07).

**Illustrative budget.** Before: 3 min compile + 19 min scanner + 6 min server (queue plus processing), serial, about 25–28 min beyond tests. After: scanner on changed modules with unchanged-file skipping, about 3 min, run in parallel with a 6-minute integration-test stage (adds nothing to the critical path); server processing 1 min with no queue. Gate result arrives before the tests finish.

### Diagnosis

1. **Scanner timing from the scanner log.** Each sensor reports its duration, and the log ends with the total:

```
INFO: Sensor JavaSensor [java] (done) | time=742318ms
INFO: Sensor JaCoCo XML Report Importer [jacoco] (done) | time=18422ms
INFO: Sensor JavaScript/TypeScript analysis [javascript] (done) | time=201877ms
INFO: CPD Executor CPD calculation finished (done) | time=64012ms
INFO: Analysis report uploaded in 9120ms
INFO: More about the report processing at https://sonar.example/api/ce/task?id=AZx...
INFO: Analysis total time: 18:52.330 s
```

   Sort sensors by time. Also look near the top for the number of files indexed, whether the analysis is a pull-request analysis, and warnings such as a shallow-clone notice or missing blame information. Check whether the Java sensor reports that it is skipping unchanged files; if it analyses every file on a pull request, find out why.

2. **Server timing from the Compute Engine API.** Each task records when it was submitted, started and finished:

```bash
curl -su "$SONAR_TOKEN:" "$SONAR_URL/api/ce/activity?component=monorepo&status=SUCCESS&ps=100" \
 | jq -r '.tasks[] | [.type, .submittedAt, .startedAt, .executedAt, .executionTimeMs] | @tsv'
#  REPORT  2026-11-30T14:02:11  2026-11-30T14:41:50  2026-11-30T14:45:58  248000
#          queue wait = startedAt - submittedAt = 39 min 39 s;  processing = 4 min 8 s

curl -su "$SONAR_TOKEN:" "$SONAR_URL/api/ce/activity_status"       # pending, inProgress, failing, pendingTime
```

   A wait much larger than the processing time is the queue. Also read the server's `ce.log` for the per-step timings of a slow task; steps that persist issues or index into the search engine dominating suggests database or search-engine capacity.

3. **Arrival pattern.** Tasks submitted per hour through the day, and how many are for commits that were superseded by a later push to the same pull request before they finished.

4. **Resources.** CPU and memory of scanner agents (a scanner starved of heap or CPU is slow for reasons unrelated to scope); Compute Engine heap and garbage collection; database latency; search-engine disk and heap.

5. **Bypass data.** How many merges happened with the check failing or pending, and how long those checks had been running. This quantifies the cost of slowness to whoever funds the fix.

### Fix

**Immediate.** Stop waiting inside the pipeline with an agent held; cancel superseded pull-request builds; raise scanner heap if it is constrained; fix shallow clones. These are configuration changes.

**Scanner: do less.**

```properties
# sonar-project.properties (per module project in the monorepo)
sonar.projectKey=monorepo:orders
sonar.sources=services/orders/src/main
sonar.tests=services/orders/src/test
sonar.java.binaries=services/orders/build/classes/java/main      # reuse classes from the build stage
sonar.java.libraries=services/orders/build/deps/*.jar
sonar.exclusions=**/generated/**,**/node_modules/**,**/*.min.js,**/testdata/**
sonar.cpd.exclusions=**/generated/**
sonar.coverage.jacoco.xmlReportPaths=services/orders/build/reports/jacoco/test/jacocoTestReport.xml
```

- Pass pull-request parameters so the analysis is a pull-request analysis (`sonar.pullrequest.key`, `sonar.pullrequest.branch`, `sonar.pullrequest.base`; many CI integrations set them automatically). Branch analysis and pull-request decoration need Developer Edition or above.
- Keep `main` analysed on every merge so the server-side cache used for pull requests is fresh.
- Leave `sonar.java.skipUnchanged` at its default (the server enables the optimisation for pull requests); verify in the log that it takes effect. Equivalent optimisations exist for some other languages and vary by version; verify for the languages you use.
- Fetch enough history: full clone or a depth that includes the merge base with the target branch.
- Split the monorepo into one SonarQube project per deployable module and scan only modules affected by the change, determined by the build tool's dependency graph (not by path matching alone, or a change to a shared library will skip its dependants). Decorating one pull request with results from several projects of a monorepo is supported from Enterprise Edition; verify for your version.

**Pipeline: parallel, non-blocking, required at merge.**

```groovy
pipeline {
  agent none
  options { disableConcurrentBuilds(abortPrevious: true) }       // a new push cancels the old run
  stages {
    stage('Build') {
      agent { label 'build' }
      steps {
        checkout scmGit(branches: scm.branches, userRemoteConfigs: scm.userRemoteConfigs,
                        extensions: [cloneOption(shallow: false, noTags: true)])
        sh './gradlew assemble test jacocoTestReport'              // unit tests: the coverage report the gate needs
        stash name: 'classes', includes: '**/build/classes/**,**/build/deps/**,**/build/reports/jacoco/**'
      }
    }
    stage('Verify') {
      parallel {
        stage('Integration tests') {                               // the slow suite; analysis overlaps with it
          agent { label 'build' }
          steps { unstash 'classes'; sh './gradlew integrationTest' }
        }
        stage('Static analysis') {
          agent { label 'build' }
          steps {
            unstash 'classes'
            withSonarQubeEnv('sonar-prod') {
              sh '''
                for m in $(./ci/affected-modules.sh "origin/$CHANGE_TARGET"); do
                  ./gradlew ":$m:sonar" \
                    -Dsonar.pullrequest.key="$CHANGE_ID" \
                    -Dsonar.pullrequest.branch="$CHANGE_BRANCH" \
                    -Dsonar.pullrequest.base="$CHANGE_TARGET"
                done
              '''
            }
          }
        }
      }
    }
  }
}
```

No `waitForQualityGate` here: the server posts the gate result to the pull request as a status check, and branch protection lists that check as required. The merge is blocked on the gate; no executor is. One ordering constraint remains: the gate's coverage condition needs a coverage report, so the scanner can only start once the unit tests that produce it have finished. That is why unit tests sit in the build stage here and the analysis runs beside the slower suites (integration tests, image build, scans). Running the scanner beside the unit tests would be faster still, but the analysis would then have no coverage data and the coverage condition would fail or be silently meaningless; do not make that trade without deciding it explicitly. For pipelines that deploy on merge to `main`, wait for the gate at that point, where the cost is paid once per merge: `sonar.qualitygate.wait=true` with `sonar.qualitygate.timeout`, or `waitForQualityGate` outside an agent.

**Server: capacity above peak arrival rate.**

- Increase Compute Engine workers (Enterprise Edition and above; set under Administration, Projects, Background Tasks; there is an upper limit, verify for your version). Each worker needs heap (`sonar.ce.javaOpts`) and adds database and search-engine load, so scale those with it.
- Splitting the monorepo into projects also helps here if your version serialises tasks belonging to the same project; verify the concurrency rules for your version.
- Delete stale branches and closed pull requests through housekeeping settings so the database stays small.
- Data Center Edition adds application-node redundancy and more processing capacity; it is an availability decision at least as much as a speed one.

**Earlier feedback.** SonarQube for IDE (formerly SonarLint) in connected mode applies the server's quality profile as the developer types, so most findings never reach a pull request. Pre-commit hooks are for checks that take a second or two on changed files: formatting, a fast linter, secret detection.

**Keep it fast.** Publish scanner duration and Compute Engine pending time as metrics; alert when the 95th percentile of time-to-gate exceeds the budget (O02).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Analyse whole monorepo on every pull request | Simple; complete | 25 minutes; bypass | Never at this size |
| Pull-request analysis with unchanged-file skipping | Large reduction for supported languages with no restructuring | Needs fresh target-branch analysis and full SCM data; some cross-file findings may only appear on the branch analysis | First step |
| One project per module, analyse affected modules | Cost proportional to change; smaller server tasks | Affected-module logic must be correct; many projects to manage; monorepo decoration needs a higher edition | Large monorepos |
| Block in the pipeline (`waitForQualityGate`) | Simple mental model; deploy cannot proceed | Holds the pipeline for queue time; agents if done carelessly | Post-merge deploy pipelines |
| Required status check at merge, pipeline not waiting | No held executors; merge still gated | Depends on decoration working; result arrives asynchronously | Pull requests |
| Make the check advisory | No delay | The gate stops being a gate (O16) | Only during a rollout phase |
| More Compute Engine workers | Removes the queue | Licence tier; database and search-engine load | When queue wait dominates |
| Analyse only on main after merge | Cheapest | Feedback after the fact; main can be red | When branch analysis is unavailable |

### How the fix itself can fail

- **Affected-module detection misses a dependant.** A change to a shared module is not analysed in the modules that use it. Guardrail: derive affected modules from the build graph; run a full analysis of all modules on `main` nightly as a backstop.
- **Pull-request analysis sees less than branch analysis.** Skipping unchanged files can miss issues that arise in unchanged code because of the change. Guardrail: the gate on `main` after merge, with fast revert; treat a red main as a stop-the-line event.
- **Stale cache.** If `main` is not analysed regularly, pull-request optimisation degrades or compares against old state. Guardrail: analyse `main` on every merge; alert if the last successful `main` analysis is older than a day.
- **Asynchronous check never reports.** A failed or stuck background task leaves the status pending and the merge blocked, or, if the check is not required, unblocked. Guardrail: required check, plus an alert on failing Compute Engine tasks and on pending time.
- **More workers overload the database.** Tasks get slower in parallel than they were in series. Guardrail: load-test, watch database and search-engine metrics, increase workers stepwise.
- **Cancelling superseded builds hides a real failure** on an intermediate commit. Acceptable for pull requests; do not apply `abortPrevious` to `main`.
- **Pre-commit hooks become slow and get skipped** with `--no-verify`. Guardrail: keep them under a couple of seconds and never rely on them as a control.

### Follow-ups

**1.** Measure both; do not guess. Scanner time is in the CI log: per-sensor durations and "Analysis total time". Server time is in the Compute Engine activity: queue wait is `startedAt − submittedAt`, processing is `executionTimeMs`. In the scenario the phrase "60 analyses queue behind a single background worker" says that at peak the server queue dominates; off-peak the scanner probably does. They have different owners and different fixes: scanner time is reduced by scope (pull-request analysis, exclusions, per-module projects, reusing compiled classes, enough CPU and heap on the agent); server time by capacity (workers, heap, database, search engine) and by reducing arrivals (cancelling superseded runs). I would put both on a dashboard as percentiles over the day, because averages hide the afternoon peak that causes the bypassing.

**2.** In four layers. Tell the scanner it is a pull request, so analysers that support it concentrate on changed files and issues are reported on changed lines only. Remove what should never be analysed: generated code, vendored dependencies, minified assets, test data. Partition: one project per module, and analyse only modules affected by the change according to the dependency graph. And make each analysis cheaper: reuse the compiled classes and dependency jars from the build instead of recompiling, give the scanner adequate memory, and keep the target branch analysed so caches are valid. Verify the result in the log: number of files analysed versus skipped. What I would not do is exclude slow modules from analysis or drop rule families wholesale to gain speed; that trades the control's meaning for its speed.

**3.** The merge should be blocked on the gate; the pipeline should not sit idle waiting for it. For pull requests, run analysis in parallel with other verification, let the server report the gate as a status check, and make that check required in branch protection. This keeps the control mandatory while removing held executors and serial waiting. For the pipeline that builds and deploys from `main`, blocking is appropriate because promotion must not continue on a failed gate; use the scanner's `sonar.qualitygate.wait=true` with a timeout, or Jenkins' `waitForQualityGate` (which needs the webhook from SonarQube to Jenkins) wrapped in a timeout and not holding an agent. In both cases a timeout must fail closed for promotion and raise an alert, because a control that passes when the server is slow is not a control.

**4.** Raise processing capacity above the peak arrival rate and remove unnecessary arrivals. Capacity: more Compute Engine workers, which requires Enterprise Edition or above; adequate Compute Engine heap; a database sized for concurrent writes; a search engine with fast disk. Past a single server, Data Center Edition provides multiple application nodes. Arrivals: cancel analyses for superseded commits, avoid analysing draft pull requests on every push if the team agrees, and avoid duplicate analyses of the same commit from multiple pipelines. Task size: smaller per-module reports process faster and fail independently. Monitor pending count and pending time, and alert before developers notice. If the licence tier does not allow more workers, the remaining levers are arrivals and task size, and it is worth stating to management what the tier costs against 60 engineers waiting each afternoon.

**5.** Everything that can be decided from the file being edited belongs as early as possible. In the IDE: the same rules as the server through connected mode, so the developer sees an issue seconds after writing it and the pull request has little left to find. In pre-commit hooks: only very fast checks on changed files, such as formatting, basic linting and secret detection; hooks are a convenience, can be skipped, and must not be treated as enforcement. In the pull-request pipeline: the authoritative analysis and gate. On `main` and nightly: whole-repository analysis, expensive cross-module checks and mutation testing (O17). The principle is that each stage catches what it can catch cheaply, and the gate remains the enforcement point; shifting left reduces how often the gate fails, which is the main reason people stop resenting it.

### What a weak answer misses

- Scanner time and server queue time are separate problems with separate fixes, and each must be measured before choosing.
- A single worker with arrivals above its service rate produces an unbounded queue; small optimisations to task time do not fix that.
- Pull-request analysis must be recognised as such, with full source-control history and a fresh target-branch analysis, for incremental optimisations to work.
- Blocking the merge does not require blocking the pipeline or holding an agent.
- Affected-module analysis needs a full-repository backstop, or cross-module regressions slip through.

Related: O02 (pipeline time budget and caching), O06 (agent capacity), O07 (waits that hold executors), O16 (gate design and rollout), O17 (mutation testing placement), O19 (what the analysis finds).

---

## O19 — Two thousand "vulnerabilities" marked won't-fix

### The 60-second answer

Bulk dismissal is what a rational developer does with a list of 2,000 findings of unknown quality, no ranking, no deadline and a one-click way to make them disappear. The process failed before the developers did. I would rebuild it on three ideas. First, reduce the list to what deserves attention: tune the rule set, separate real data-flow findings from pattern matches, and rank by exploitability and exposure rather than by the tool's severity label alone, so the first screen a team sees holds a dozen items that matter. Second, make a dismissal a recorded decision rather than a click: a reason from a fixed list, a written justification, a second person for anything above low severity, restricted permission to dismiss, no bulk action on security findings, and an expiry on accepted risk. Third, give auditors evidence that is generated by the system: every finding's history, remediation times against stated deadlines, and a periodic sampled re-review of dismissals with the results recorded. The 1,400 existing dismissals are reopened in priority order, starting with injection findings, since the audit has already shown that at least one of them is a real SQL injection. And I would be clear about scope: static analysis is one control; dependencies, secrets, configuration and authorisation logic need their own.

### Mechanism from first principles

**What the tool reports.** A static analyser reasons about code without running it, and its findings fall into two classes with different confidence.

- *Pattern or syntactic rules* match a shape: a hard-coded credential, a weak hash algorithm, a SQL string built by concatenation. They cannot tell whether the concatenated value is attacker-controlled, so many matches are harmless.
- *Taint analysis* tracks data from a *source* (an HTTP parameter, a message payload) through assignments and calls, across methods and files, to a *sink* (query execution, command execution, file path, HTML output), and reports a path that passes no *sanitiser*. This is how real injection is found, and such findings are far more often true. In SonarQube, taint analysis is a commercial-edition feature.

SonarQube turns this distinction into two kinds of result:

| | Vulnerability (a security issue) | Security Hotspot |
|---|---|---|
| Meaning | The analyser believes the code is exploitable as written | The code is security-sensitive; a person must decide |
| Typical origin | Taint analysis, definite misconfiguration | Pattern rules: SQL formatting, weak cryptography, disabled CSRF protection, permissive CORS |
| Expected action | Fix (or justify why not) | Review, then mark Safe, Acknowledged or Fixed |
| States | Open, then Fixed, False Positive, or Accepted (called "Won't Fix" in older versions) | To Review, then Acknowledged, Fixed or Safe |
| In the default gate | "No new issues" | "All new hotspots reviewed" |

The scenario's "2,000 vulnerabilities" is almost certainly a mixture, and treating a hotspot as an accusation ("you have a vulnerability") is how the tool loses credibility on day one.

**Why 1,400 dismissals happened.** Suppose a careful review takes five minutes per finding: 2,000 findings are 10,000 minutes, about 167 hours, over four engineer-weeks, with no time allocated. If the first twenty findings a developer opens are test code, dead code and non-exploitable patterns, the estimated precision of the tool is near zero and the remaining 1,980 are discounted. A bulk-change action then lets one person close hundreds in a minute. The cost of a wrong dismissal is deferred and falls on someone else; the cost of review is immediate and personal. The outcome is predictable.

**Why the SQL injection was dismissed.** The likely justification was "internal admin tool, not exposed". That reasons about reachability from the internet and ignores the rest of the threat model: an admin tool runs with high database privileges, is reachable by anyone on the internal network (including a compromised laptop), by a browser that an attacker can drive through cross-site request forgery, and by any other internal service that can be made to issue requests. "Internal" lowers likelihood and usually raises impact.

```java
// what was dismissed
String q = request.getParameter("q");
List<Map<String, Object>> rows = jdbcTemplate.queryForList(
    "SELECT id, email, role FROM users WHERE email LIKE '%" + q + "%'");

// q = "' UNION SELECT id, password_hash, role FROM users --"   returns password hashes
```

A taint rule reports this as a vulnerability (source: request parameter; sink: query execution; no sanitiser). A pattern rule reports the concatenation as a hotspot. Either way the decision "safe" required someone to trace `q` to its origin, and nobody did.

**Risk is a product of factors, not a severity label.**

```
 priority ~ confidence (taint path vs pattern)
          x exploitability (reachable source? authentication needed? known technique?)
          x exposure (internet-facing, partner-facing, internal, batch-only)
          x impact (data classification, privileges of the component)
```

A "critical" pattern match in a test fixture ranks below a "major" taint path from a public endpoint to a query.

### Diagnosis

1. **Composition of the 2,000.** By type (vulnerability or hotspot), by rule, by project, and whether in main or test code. The rules facet shows where the volume is; ten rules usually account for most findings.

```bash
auth=(-su "$SONAR_TOKEN:")
# parameters differ between versions (older: types=VULNERABILITY&resolutions=FALSE-POSITIVE,WONTFIX);
# check /web_api on your server
curl "${auth[@]}" "$SONAR_URL/api/issues/search?impactSoftwareQualities=SECURITY&facets=rules,projects&ps=1" \
  | jq '.total, (.facets[] | {(.property): .values[:10]})'
```

2. **Evidence of how dismissals were made.** Each issue has a changelog with user, timestamp and comment.

```bash
curl "${auth[@]}" "$SONAR_URL/api/issues/search?impactSoftwareQualities=SECURITY&issueStatuses=FALSE_POSITIVE,ACCEPTED&ps=500&p=1" \
  | jq -r '.issues[].key' > dismissed.txt
while read -r k; do
  curl "${auth[@]}" "$SONAR_URL/api/issues/changelog?issue=$k" \
   | jq -r --arg k "$k" '.changelog[] | select(any(.diffs[]; .key=="issueStatus" or .key=="resolution"))
                         | [$k, .user, .creationDate] | @tsv'
done < dismissed.txt | sort -k2,3 > dismissal-log.tsv
cut -f2,3 dismissal-log.tsv | cut -c1-30 | uniq -c | sort -rn | head      # same user, same minute, hundreds of rows
```

   Hundreds of status changes by one account within a minute and no comments is the audit finding, stated factually.

3. **Find the dangerous dismissals first.** Among dismissed items, select injection-class rules (SQL, command, path traversal, deserialisation, server-side request forgery) and anything from taint analysis. Then order by the exposure of the project. That list, perhaps 100 to 200 items, is re-reviewed immediately; the remainder by sampling.

4. **Measure the tool's precision.** Take a random sample of 100 open findings and have a security engineer and a developer classify them: true and worth fixing, true but negligible, false. Do it per rule for the top rules. This yields a number to quote ("62% of findings from these ten rules are real") and a list of rules to tune.

5. **Who can dismiss.** List holders of the permissions that allow changing issue and hotspot status ("Administer Issues", "Administer Security Hotspots") per project. If it is "everyone", that is the control gap.

### Fix

**Immediate.**

- Fix the SQL injection, and search for the same pattern across the organisation (it is rarely alone).

```java
String q = request.getParameter("q");
String pattern = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%";
List<Map<String, Object>> rows = jdbcTemplate.queryForList(
    "SELECT id, email, role FROM users WHERE email LIKE ? ESCAPE '\\'", pattern);
```

  The bound parameter removes the injection; escaping `%` and `_` is a separate correctness point for `LIKE`. Also check the tool's database account: an admin search screen does not need rights to read password hashes.
- Remove the bulk path: restrict the dismissal permissions to a small group per team plus security champions, and reopen the 1,400 dismissals in the priority order from the diagnosis.

**The triage policy, written down and versioned.**

```yaml
# security-triage-policy.yaml
ranking:                         # first match wins
  - name: P1
    when: { confidence: taint, exposure: [internet, partner] }
    remediate_within: 7d
  - name: P2
    when: { confidence: taint, exposure: [internal] }
    remediate_within: 30d
  - name: P2
    when: { type: hotspot, category: [sql-injection, command-injection, auth], exposure: [internet, partner] }
    review_within: 7d
  - name: P3
    when: { severity: [high, blocker] }
    remediate_within: 90d
  - name: P4
    when: {}                     # everything else: fix when the code is touched (new-code gate)

dismissal:
  reasons: [false-positive, mitigated-elsewhere, test-or-dead-code, risk-accepted]
  justification_required: true   # free text: what was checked, where the mitigation is
  second_reviewer: { required_for: [P1, P2, P3], from: [security-champions, appsec] }
  risk_accepted: { approver: service-owner, expires_after: 180d }
  bulk_change: forbidden
audit:
  sample_per_quarter: 150        # random sample of dismissals re-reviewed by appsec
  record: reviewer, decision, date; overturned dismissals reopen and count against the rule or team trend
```

The deadlines are examples; set them from the organisation's risk appetite and regulatory obligations. Exposure and data classification come from the service catalogue, not from the developer's memory.

**Enforcement in the flow of work.**

- New findings are stopped by the quality gate on new code (no new issues; all new hotspots reviewed), so the backlog cannot grow (O16).
- Suppression in source (`// NOSONAR`, `@SuppressWarnings`) is the unrecorded twin of dismissal. A pipeline check keeps it visible:

```groovy
stage('Suppression check') {
  when { changeRequest() }
  steps {
    sh '''
      set -euo pipefail
      git diff -U0 "origin/$CHANGE_TARGET"...HEAD -- '*.java' \
        | grep -E '^\\+.*(NOSONAR|@SuppressWarnings\\("(java|javasecurity):)' > new-suppressions.txt || true
      if [ -s new-suppressions.txt ] && ! ./ci/pr-has-label.sh security-reviewed; then
        echo "New analysis suppressions need a security-champion review:"; cat new-suppressions.txt; exit 1
      fi
    '''
  }
}
```

- A scheduled job exports the evidence the auditor wants: open findings by priority and age against deadline, dismissals with reason, justification and both reviewers, and the result of the quarterly sample.

**Noise reduction** (follow-up 4) runs in parallel; without it, the process above will be resented and evaded.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Anyone can dismiss, no record | No friction | The scenario: unreviewable, unauditable, real findings lost | Never for security findings |
| Central security team triages everything | Consistent, expert decisions | Bottleneck; no code context; developers disengage; does not scale to 2,000 | Small organisations; P1 confirmation only |
| Developers triage, second reviewer for dismissals, sampled audit | Decisions made with code context; four-eyes control; scales | Needs trained security champions; some inconsistency | Default |
| Fix everything the tool reports | Simple rule; no argument | Large cost on noise; risky edits to legacy code; delays real fixes | Only on new code, where volume is small |
| Rank by tool severity only | Easy to implement | Ignores exposure and confidence; a test-code "critical" outranks a real injection | As one input, never the only one |
| Turn off noisy rules | Restores trust; shortens the list | Possible missed findings from those rules | When measured precision of a rule is low and its class is covered elsewhere |
| Expiring risk acceptance | Forces re-examination as context changes | Recurring work | All accepted risks above the lowest tier |

### How the fix itself can fail

- **The second review becomes a rubber stamp.** Two developers on the same team approve each other's dismissals. Guardrail: reviewer from the champion or security group for higher tiers; the sampled audit measures overturn rate per reviewer.
- **Dismissal moves into the source code.** With the UI path controlled, people add `NOSONAR`. Guardrail: the suppression check above, and a report of suppressions per repository.
- **Reopening 1,400 items recreates the overload.** Guardrail: reopen in ranked batches; injection and taint findings first; sample the long tail rather than re-reviewing all of it.
- **Deadlines without capacity.** Remediation times are missed everywhere, and the process loses authority as the gate did in O16. Guardrail: size the P1 and P2 lists first; agree capacity with engineering management; report breaches upward.
- **Exposure data is wrong.** A service marked internal is reachable through a gateway route. Guardrail: derive exposure from infrastructure (ingress and gateway configuration) where possible, and review the mapping.
- **Rule tuning removes a real class.** Guardrail: every deactivated security rule has a recorded reason and a compensating control; changes to the security profile need security-team approval (O21).

### Follow-ups

**1.** A vulnerability is a finding the tool asserts is a weakness needing a code change: typically a tainted path from an untrusted source to a sensitive sink, or a definite insecure configuration. A security hotspot is a location where security-sensitive code is used and a human needs to check whether it is safe in context: a SQL string built dynamically, a use of a weak hash, a cookie without a secure attribute, a regular expression that may backtrack. The workflow differs: a vulnerability is fixed or explicitly dismissed (false positive, or accepted); a hotspot is reviewed and given a status (To Review, Acknowledged, Fixed, Safe), and the measure of interest is the percentage reviewed, not the count. The distinction matters for process design: hotspots are a review queue with an expected high rate of "safe", so reviewing them is normal work and marking one safe is not a failure; vulnerabilities carry a presumption of exploitability, so dismissing one needs stronger justification. Mixing them in one number, as "2,000 vulnerabilities", guarantees a credibility problem.

**2.** By likelihood of exploitation times consequence, using facts the tool does not have. Confidence: taint-analysis findings before pattern matches. Exploitability: is the source reachable by an attacker, with or without authentication; is the technique well known (injection, deserialisation, path traversal)? Exposure: internet-facing, partner-facing, internal, offline. Impact: data classification and the privileges of the component (an admin tool with broad database rights is high impact even if internal). Location: production code before test code; live code before dead code. That gives a small top tier with a short deadline, a middle tier with a longer one, and a long tail handled opportunistically when the code is touched. New findings are held to a stricter standard than old ones because they are cheap to fix at the time of writing. I would publish the ranking logic so developers can predict it, and review the top tier weekly with security champions.

**3.** The developer who knows the code proposes; someone else confirms. For low-tier findings a single developer decision with a reason and justification is enough. For anything higher, a second reviewer from a trained group (security champions within engineering, or application security) must agree. "Risk accepted" is not a developer's decision: it is the service owner's, recorded with an expiry. The record contains: the finding, the reason category, a justification specific enough to be checked (which sanitiser, which control, which line), the two identities, and the date. It must be tamper-evident, which the tool's issue changelog provides if permissions to change status are limited and administrative actions are logged. Bulk status change is disabled for security findings. Each quarter a random sample of dismissals is independently re-reviewed; with a sample of about 150, finding zero wrong dismissals gives 95% confidence that fewer than 2% are wrong (0.98^149 ≈ 0.05). Overturned dismissals are reopened and the pattern is fed back.

**4.** Treat precision as a property to be managed. Measure it per rule from samples and from the dismissal data itself (a rule whose findings are dismissed as false positive 90% of the time, after review, is a tuning candidate). Then: remove or downgrade rules with poor precision in this codebase; scope security rules to production code and exclude test fixtures and generated code; teach the analyser about the organisation's own sanitisers, validators and safe wrappers where the product supports custom taint configuration (verify for your edition), so that data passing through them is no longer flagged; and remove whole classes at the root by providing safe-by-default libraries (a query API that only accepts bound parameters, an HTML templating layer that escapes by default), after which a remaining finding of that class is almost always real. Keep a feedback channel: a developer who reports a false positive gets a response and, where justified, a rule change for everyone. Fewer, truer findings do more for security than a longer list.

**5.** Anything not visible in the code's data flow. Authorisation and business-logic flaws: a missing ownership check on an object identifier, a workflow step that can be skipped, a price that can be negative. Configuration and environment: an open storage bucket, a permissive network policy, default credentials, missing TLS, which need infrastructure-as-code and cloud-posture scanning. Third-party components: vulnerable dependencies need software composition analysis (O20). Secrets in history need secret scanning. Runtime behaviour: flows through reflection, dynamic dispatch, serialisation frameworks, message queues and across service boundaries are often lost by the analysis; race conditions and time-of-check/time-of-use bugs; denial of service through resource use. Design-level weaknesses: missing rate limiting, weak session design, trust placed in the wrong component. So static analysis is complemented by dependency and container scanning, secret detection, dynamic testing of running applications, penetration tests on high-risk systems, threat modelling at design time, and code review by people who know the domain. The claim to an auditor is "static analysis is one of several controls, and here is what each covers".

### What a weak answer misses

- Hotspots and vulnerabilities are different kinds of result with different workflows; counting them together misrepresents the tool and discredits it.
- Bulk dismissal is a predictable response to volume and noise; the fix has to reduce noise and rank findings, not only add approval steps.
- "Internal" is not a reason to dismiss an injection: internal tools are reachable by compromised hosts and browsers and usually hold high privileges.
- Dismissal needs a second person, a reason that can be checked, restricted permissions and sampled re-review; source-level suppressions are the same act by another route.
- Static analysis does not see authorisation logic, configuration, dependencies or secrets.

Related: O16 (new-code gate stops growth), O17 (exclusions and gaming), O20 (dependency vulnerabilities), O21 (governing rule changes and overrides), O05 (secrets in CI), O14 (evidence for audit).

---

## O20 — A critical vulnerability in a library used "somewhere"

### The 60-second answer

Eleven days were spent mostly on finding out, not on fixing. With 500 services and no inventory, "are we affected?" is answered by asking 60 teams to look, which takes days and yields answers of unknown accuracy, because the library usually arrives transitively and is hidden inside fat jars and container images. The capability that makes this a one-day response has four parts. An inventory: every build produces a software bill of materials (SBOM) for the artifact it ships, stored centrally and joined to what is actually deployed, so "which running workloads contain log4j-core below 2.17.1, and which of those are internet-facing?" is a query that returns in seconds. A prioritisation model: exposure, exploitability and data sensitivity, agreed in advance. Mitigations that do not need a build: edge rules, egress restrictions and configuration switches, applied within the hour to buy time. And a routine upgrade path: versions centralised in a shared platform bill of materials, automated upgrade pull requests, and pipelines fast and trusted enough that a version bump across hundreds of repositories merges and deploys the same day. Verification is done from running workloads, not from merged pull requests. The uncomfortable part is that the fourth item cannot be built during the emergency; it exists because dependency upgrades are already a weekly, boring event.

### Mechanism from first principles

**Why nobody knew.** There are three different answers to "what does this service depend on?", and only one of them matters in an incident.

```
 declared     pom.xml / build.gradle                       what developers see
 resolved     the full transitive graph after version      what `dependency:tree` shows for one
              mediation, per configuration                  repository at one commit
 deployed     the jars inside the image digest that is     what an attacker reaches
              running in each environment right now
```

A logging library is rarely declared; it arrives through a framework starter or a client library. It is packaged inside a Spring Boot executable jar (under `BOOT-INF/lib`), or relocated into a shaded jar where its Maven coordinates disappear, or sits in a base image or a vendor product. Deployed versions lag source: a service last deployed four months ago runs what was resolved four months ago. Searching source repositories therefore gives both false negatives (shaded, vendored, third-party products) and false positives (already fixed in source, not deployed).

**Where eleven days go, and what one day needs.** Without inventory, each of 500 services needs someone to check out the right commit, run the dependency tree, and confirm the deployed version: at 30 minutes each that is 250 hours of work, spread across teams with other priorities and a weekend in the middle.

| Phase | Eleven-day response | One-day response |
|---|---|---|
| Are we affected, and where? | Days 1–4: email, spreadsheets, repeated corrections | Minutes: query SBOM inventory joined to deployments |
| What first? | Days 2–5: argued per team | Minutes: precomputed exposure tiers |
| Reduce risk before patching | Ad hoc, partial | Hour 1: edge rule, egress block, configuration switch |
| Produce fixed artifacts | Days 4–9: 500 manual pull requests; slow or flaky pipelines; some services have not built in a year | Hours: one platform BOM release, automated pull requests, auto-merge on green |
| Deploy | Days 6–11: release calendars, manual approvals | Hours: standard-change path (O14), progressive rollout |
| Confirm | Assumed from tickets closed | Query running workloads until the count is zero |

**The reference case.** Log4Shell (CVE-2021-44228, disclosed 9 December 2021, CVSS 10.0) was remote code execution in Log4j 2 through JNDI lookups in logged strings. It illustrates two further mechanics. The fix was iterative: 2.15.0 was followed by 2.16.0, 2.17.0 and 2.17.1 within weeks as further issues were found, so organisations had to roll out a logging upgrade several times; a one-off heroic effort does not survive that, a routine does. And the early configuration mitigation, `log4j2.formatMsgNoLookups=true`, applied only to versions 2.10 and later and was subsequently shown to be incomplete; removing the `JndiLookup` class from the jar was the more robust interim measure. Mitigations buy time and can be wrong, so they are never the end state.

**The inventory, as a data flow.**

```
 build (CI)                       registry                 inventory (e.g. Dependency-Track)
 ----------                       --------                 ---------------------------------
 compile -> image @ digest  --->  image
 SBOM of the image (CycloneDX) -> attestation on digest -> component index: (service, digest) -> components
                                                                     ^
 clusters: which image digests are running, per namespace  ----------+   join on digest
 service catalogue: owner, tier, exposure, data class      ----------+   join on service

 query: component = log4j-core, version < 2.17.1
        -> services, running digests, environments, owners, exposure
```

The join key is the image digest. An SBOM that cannot be tied to what is running answers a different question.

### Diagnosis

During the incident, in this order.

1. **Query the inventory.** If SBOMs exist, this is one search by component coordinates or package URL across the portfolio. Directly on stored CycloneDX documents:

```bash
for f in sboms/*.cdx.json; do
  jq -r --arg f "$f" '.components[]
      | select(.group=="org.apache.logging.log4j" and .name=="log4j-core")
      | [$f, .version, .purl] | @tsv' "$f"
done | sort -t$'\t' -k2,2V
```

2. **If they do not exist, generate them from what is deployed, not from source.** List the distinct images actually running, then scan each image.

```bash
kubectl get pods -A -o json \
 | jq -r '.items[] | .metadata.namespace as $ns
          | .status.containerStatuses[]? | [$ns, .image, .imageID] | @tsv' | sort -u > running-images.tsv

cut -f3 running-images.tsv | sed 's#^.*://##' | sort -u | while read -r ref; do
  syft "$ref" -o cyclonedx-json > "sboms/$(echo "$ref" | tr '/:@' '___').cdx.json"
  grype "$ref" --only-fixed                         # or: trivy image --severity CRITICAL "$ref"
done
```

   Image scanners open nested archives, so libraries inside executable jars are found. Shaded copies without metadata may not be; for a known class, search for it directly as a second check:

```bash
unzip -l app.jar | grep -i 'log4j-core'                       # nested library in a fat jar
unzip -l app.jar | grep 'core/lookup/JndiLookup.class'        # shaded or repackaged copy
```

3. **For one repository, explain how it got there.**

```bash
./mvnw -q dependency:tree -Dincludes=org.apache.logging.log4j:log4j-core
./gradlew dependencyInsight --dependency log4j-core --configuration runtimeClasspath
```

4. **Join to exposure.** From the service catalogue and ingress or gateway configuration: which affected services accept traffic from the internet or partners, and which process attacker-influenced strings at all.

5. **Look for exploitation already under way.** Edge and application logs for the exploit's signature, and outbound connection logs from workloads to unexpected destinations. Patching does not evict an attacker who is already in.

6. **Do not forget what you did not build:** vendor products, appliances, managed agents, build tools and CI plugins. Ask suppliers for their statements and SBOMs.

### Fix

**Hour one: mitigate without a build.** Block the exploit pattern at the edge (web application firewall rule; expect bypasses through obfuscation); restrict outbound traffic from workloads so a callback to an attacker-controlled server fails (default-deny egress is the mitigation that works against the whole class); apply a configuration switch where one exists and is valid for the versions you run; for stragglers, patch the artifact in place, which for Log4Shell was:

```bash
zip -q -d log4j-core-*.jar org/apache/logging/log4j/core/lookup/JndiLookup.class
```

Record each mitigation with an owner and an expiry, because each will be forgotten otherwise.

**Durable 1: an SBOM for every artifact, stored and linked.**

```groovy
stage('SBOM and scan') {
  steps {
    sh '''
      set -euo pipefail
      digest=$(cat image.digest)                                   # registry.example/orders@sha256:...
      syft "$digest" -o cyclonedx-json > sbom.cdx.json
      grype sbom:sbom.cdx.json --fail-on critical                  # known-critical findings fail the build
      cosign attest --type cyclonedx --predicate sbom.cdx.json "$digest"
      curl -sf -X POST "$DTRACK_URL/api/v1/bom" -H "X-Api-Key: $DTRACK_API_KEY" \
           -F autoCreate=true -F projectName=orders -F "projectVersion=${digest##*@}" \
           -F bom=@sbom.cdx.json
    '''
  }
}
```

OWASP Dependency-Track ingests CycloneDX documents, re-evaluates stored components continuously as new advisories are published (so yesterday's clean artifact is flagged today without a rebuild), and supports searching for a component across all projects. Build-tool plugins (the CycloneDX Maven and Gradle plugins) give a more exact dependency graph than image scanning; image scanning also sees the base image and the runtime. Use both where it matters. The deployment system records the digest deployed per environment, which completes the join. (Check the Dependency-Track API reference for your version.)

**Durable 2: versions decided in one place.** A platform BOM that every service imports; overriding one version there and releasing the BOM changes it for everyone at their next build.

```xml
<!-- platform-bom/pom.xml : first import wins in Maven, so the override precedes the framework BOM -->
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>org.apache.logging.log4j</groupId><artifactId>log4j-bom</artifactId>
      <version>2.17.1</version><type>pom</type><scope>import</scope>
    </dependency>
    <dependency>
      <groupId>org.springframework.boot</groupId><artifactId>spring-boot-dependencies</artifactId>
      <version>${spring-boot.version}</version><type>pom</type><scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

```groovy
// Gradle service build
dependencies {
    implementation platform("com.example.platform:platform-bom:2026.11.3")
    constraints {
        implementation("org.apache.logging.log4j:log4j-core:2.17.1") {
            because "CVE-2021-44228 and follow-ups; remove once the platform BOM carries it"
        }
    }
}
```

With the Spring Boot parent or its Gradle plugin, setting the `log4j2.version` property achieves the same for a single service. A build rule prevents regression (verify the exclude syntax for your enforcer plugin version):

```xml
<plugin>
  <groupId>org.apache.maven.plugins</groupId><artifactId>maven-enforcer-plugin</artifactId>
  <executions><execution><goals><goal>enforce</goal></goals><configuration><rules>
    <bannedDependencies>
      <excludes><exclude>org.apache.logging.log4j:log4j-core:(,2.17.1)</exclude></excludes>
      <searchTransitive>true</searchTransitive>
    </bannedDependencies>
  </rules></configuration></execution></executions>
</plugin>
```

**Durable 3: upgrades as routine.** Automated pull requests (Renovate or Dependabot) in every repository, grouped and auto-merged when the pipeline is green for low-risk updates, immediate for security updates:

```json
{
  "$schema": "https://docs.renovatebot.com/renovate-schema.json",
  "extends": ["config:recommended"],
  "vulnerabilityAlerts": { "labels": ["security"], "automerge": true },
  "packageRules": [
    { "matchPackageNames": ["com.example.platform:platform-bom"], "automerge": true },
    { "matchUpdateTypes": ["minor", "patch"], "matchCurrentVersion": "!/^0/", "automerge": true },
    { "matchUpdateTypes": ["major"], "dependencyDashboardApproval": true }
  ]
}
```

This only works if the pipeline is fast (O02), the tests are trusted (O03), every service builds and deploys regularly, and deployment of a dependency bump is a standard change (O14).

**Durable 4: verification from running state** (follow-up 5), and an exercise: once or twice a year, pick a harmless library and run the drill ("find every running workload containing X below version Y") against a time target.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Source-level dependency scanning only | Easy; integrated in the repository host | Sees declared and resolved, not deployed; misses base images and shaded code | Necessary, not sufficient |
| SBOM per built image, stored centrally | Answers "what is in the artifact"; re-evaluated as advisories appear | Pipeline step, storage, a service to run | Baseline for any organisation of this size |
| SBOM joined to running digests | Answers "what is exposed now"; enables verification | Needs deployment inventory and consistent service identity | Required for a one-day response |
| Central platform BOM | One change fixes versions for all services | Platform team becomes a dependency; teams pinned to combinations; overrides must be controlled | Many services on a common stack |
| Each team manages versions | Autonomy | 500 separate upgrades in an emergency | Only for a truly heterogeneous stack, with automation |
| Auto-merge dependency updates | Upgrades are continuous and small | A bad release of a dependency propagates fast; relies on tests | Patch and minor updates with good tests and progressive delivery |
| Edge and egress mitigations | Minutes to apply; cover unpatched and unknown systems | Incomplete; signatures are bypassed; can break legitimate traffic | Always first, never last |
| Runtime reachability analysis | Shrinks the list to code that can execute | Tooling cost; false negatives are dangerous | To order work, not to exclude services from patching |

### How the fix itself can fail

- **The SBOM is incomplete.** Shaded or vendored copies, native libraries and files copied into the image are missed. Guardrail: combine build-graph and image-scan SBOMs; for a specific emergency, search for the class or file signature as well.
- **The inventory is stale or not joined.** SBOMs exist for builds, but nobody knows which build is running. Guardrail: the digest is the key everywhere; the deployment system reports it; a reconciliation job flags running digests with no SBOM.
- **Auto-merge ships a broken or malicious dependency release.** Guardrail: a minimum release age before adoption for non-security updates, lock files or pinned versions, progressive delivery with automatic rollback, and a private proxy repository.
- **The platform BOM bump breaks services** through an incompatible transitive change. Guardrail: the BOM has its own pipeline that builds and tests a set of representative services before release.
- **Mitigations are left in place and forgotten**, or give false assurance. Guardrail: each has an expiry and an owner; removal is part of closing the incident.
- **Services that cannot be built.** A service untouched for 18 months fails to build with current tooling, and the emergency becomes a migration. Guardrail: scheduled rebuild and redeploy of every service (for example monthly) even without changes, which also refreshes base images.
- **Alert fatigue from vulnerability scanners** (thousands of low-relevance findings) hides the one that matters. Guardrail: prioritise as in follow-up 2; gate builds only on fixable, high-priority findings.

### Follow-ups

**1.** By generating a bill of materials at build time for each immutable artifact, storing it against the artifact's digest, and recording which digest runs where. The SBOM (CycloneDX or SPDX format) lists components with versions and package URLs, including transitive ones. Produce it from the build tool for accuracy of the dependency graph and from the final image (Syft, Trivy) to include the base image and anything copied in; attach it to the image as a signed attestation so it travels with the artifact; and send it to a portfolio store such as OWASP Dependency-Track, which indexes components across all projects and re-checks them against new advisories. Then close the loop with deployment data: clusters report running image digests; the catalogue maps digests to services, owners and exposure. Things not built in-house (vendor software, appliances) are covered by supplier SBOMs or statements, and by network-level controls where neither is available. The test of the capability is a timed drill, not the existence of a tool.

**2.** Exposure first, then exploitability, then impact. Tier 1: affected workloads reachable from the internet or by partners, especially where attacker-supplied strings reach the vulnerable function before authentication. Tier 2: internal services that process data originating outside (a queue consumer logging a user-supplied field is reachable in practice even though it has no ingress). Tier 3: internal services with only trusted inputs; batch and tooling. Within tiers, order by data sensitivity and privilege. External signals adjust urgency: presence in the Known Exploited Vulnerabilities catalogue published by CISA (the US Cybersecurity and Infrastructure Security Agency) means exploitation is happening; the Exploit Prediction Scoring System (EPSS) estimates the probability of exploitation; CVSS describes severity but not likelihood. Reachability analysis (is the vulnerable code path ever invoked?) can reorder work but I would not use it to exempt a service from an eventual patch for a remote-code-execution flaw. With numbers: if 140 of 500 services contain the library and 35 of those are internet-facing, the first hours go to those 35 and to edge mitigations covering all 140.

**3.** Several layers, fastest first. At the edge: firewall or gateway rules matching the exploit pattern; useful within minutes, bypassable by obfuscation, so treated as partial. On the network: deny outbound connections from workloads except to known destinations, which defeats exploits that need to fetch a payload or call back; this is the strongest generic control and should exist before any incident. By configuration: a flag that disables the vulnerable feature, if the vendor documents one for the version you run (for Log4Shell, `log4j2.formatMsgNoLookups=true` on 2.10 and later, later found incomplete). By modifying the artifact or runtime: removing the vulnerable class from the jar, which is crude but effective, or a runtime protection agent. By reducing exposure: taking a non-essential endpoint or service offline. And detection: alert on exploit signatures and unusual outbound traffic. Every mitigation is recorded with an owner and removed when the patched version is confirmed running.

**4.** Make the emergency path identical to the weekly path. Centralise versions in a platform BOM (Maven `dependencyManagement` import, Gradle platform) so most services inherit versions rather than choosing them. Run an update bot in every repository with grouping and auto-merge for low-risk updates, so upgrades arrive as small, frequent, tested changes and the backlog of outdated dependencies stays short (a service three major versions behind cannot take a one-line patch). Keep pipelines fast and deterministic, and deployments automated with progressive rollout, so a merged update reaches production without a meeting. Rebuild and redeploy every service on a schedule so that none is unbuildable when needed. Measure it: median age of dependencies, time from upstream release to production, percentage of services that deployed in the last 30 days. During the emergency the platform team releases one BOM version, the bot opens 500 pull requests, green ones merge and deploy, and people spend their time on the red ones.

**5.** From what is running, not from what was merged. The query that started the response ("running workloads whose image contains the vulnerable component") is re-run until it returns nothing, per environment and region; that needs the SBOM-to-digest-to-deployment join, and it catches the cases ticket tracking misses: a merged fix that was never deployed, a deployment that rolled back, an old ReplicaSet still serving, a scaled-to-zero job with an old image, a forgotten environment. Independently, scan the images of running workloads with a vulnerability scanner as a cross-check, and for the highest tier confirm in the runtime itself (the library version on the classpath, or absence of the vulnerable class). Prevent regression: a build rule banning the vulnerable versions, an admission policy that rejects images whose attested SBOM contains them, and the inventory's continuous re-evaluation alerting if one reappears. Close the incident on the verified zero, then review detection logs for signs of exploitation during the exposed window.

### What a weak answer misses

- The bottleneck was knowledge, not patching: without an inventory tied to deployed artifacts, most of the eleven days are spent finding out.
- Declared, resolved and deployed dependencies are three different things; fat jars, shaded jars, base images and vendor products hide components from source-level tools.
- Speed in an emergency comes from the routine: central version management, automated upgrade pull requests, fast pipelines and regular redeployment have to exist beforehand.
- Mitigations at the edge and egress buy time but are partial and sometimes wrong; they need expiry and follow-through.
- Verification must come from running workloads, and the fix often has to be repeated as follow-up advisories appear.

Related: O02 (fast pipelines), O03 (trusted tests for auto-merge), O05 (CI as a supply-chain target), O08 (plugin and platform upgrades), O14 (standard changes for routine updates), O19 (static-analysis triage), O26 (version tagging of running workloads).

---
