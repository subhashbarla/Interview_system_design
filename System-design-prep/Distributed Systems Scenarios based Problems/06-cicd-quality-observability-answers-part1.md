# 06 — Answers, Part 1: CI/CD, Code Quality & Observability (O01–O10)

Staff-level reference answers for `06-cicd-quality-observability-questions.md`. Question IDs and follow-up numbers match the question sheet.

## O01 — The Jenkins controller died and 400 engineers stopped shipping

### The 60-second answer

Two separate failures happened: an operational one (a disk filled because nothing bounded build history) and an architectural one (the only copy of 2,300 job definitions, the credentials, and the only route to production all lived on one machine). Recovery is: free or replace the disk, repair any truncated XML, start the controller with builds paused, restore what is missing from the three-week-old backup, and rebuild hand-made jobs from repositories. The redesign treats the controller as disposable. Open-source Jenkins has no built-in high availability (HA) for the controller, so I do not try to make one controller immortal; I make it rebuildable in minutes from a container image, Jenkins Configuration as Code (JCasC) YAML, a pinned plugin list and `Jenkinsfile`s that live in repositories. Build logs and artifacts go to object storage and an artifact repository, the controller runs zero executors, large tenants get their own controllers, and there is a rehearsed break-glass deploy path that does not pass through Jenkins at all. I state a recovery time objective (RTO) of 30 minutes and a recovery point objective (RPO) of "last Git commit" for configuration, and I prove both with a monthly restore drill.

### Mechanism from first principles

A Jenkins controller is one Java Virtual Machine (JVM) whose database is a directory tree, `JENKINS_HOME`. There is no external database: every job, build record, credential and plugin is a file, mostly XML, written in place.

```
JENKINS_HOME/
  config.xml                  global configuration (security realm, clouds, executors)
  *.xml                       per-plugin global configuration
  credentials.xml             credentials, encrypted
  secrets/master.key          key that protects the other keys
  secrets/hudson.util.Secret  key that encrypts credential values (itself encrypted by master.key)
  plugins/*.jpi               plugin binaries       <- reproducible from a plugin list
  jobs/<job>/config.xml       job definition        <- reproducible only if defined as code
  jobs/<job>/builds/<n>/log   console log           <- unbounded unless discarded
  jobs/<job>/builds/<n>/archive/   archived artifacts  <- unbounded unless discarded
  jobs/<job>/builds/<n>/workflow/  pipeline step graph (one file per step in durable modes)
  fingerprints/               artifact fingerprints
  nodes/  users/  logs/
  workspace/                  only if builds run on the controller
```

Why a full disk kills it rather than degrading it:

1. Jenkins saves configuration by writing a temporary file and renaming it over the original. With zero free blocks the write fails; depending on the code path a file can be left zero-length or truncated. At the next start, Jenkins parses every `config.xml` and build record; an unparseable global `config.xml` aborts start-up, and unparseable job files show up as failed-to-load items.
2. Running pipelines persist their program state on every step. When that fails the build dies, and may not be resumable.
3. The JVM itself needs temporary space (plugin extraction under `plugins/`, the `war/` directory, heap dumps). A controller that cannot unpack plugins does not start.

The growth arithmetic shows this was a matter of time. Illustrative but realistic numbers: 400 engineers at 8 builds each per day is 3,200 builds a day. At 5 MB of console log and 40 MB of archived artifacts per build, that is 3,200 × 45 MB = 144 GB per day. A 2 TB volume lasts 14 days with no discard policy. Inodes run out too: a pipeline build in a durable mode writes one small file per step, so a 300-step build leaves about 300 files; 3,200 builds a day is roughly a million files a day.

Why the outage lasted five hours for a production fix: the controller was simultaneously the scheduler, the configuration store, the credential store, the artifact store and the deploy tool. Losing one disk removed all five. The fix is to give each of those roles its own home with its own durability:

```
                Git (source of truth)                    Object store / artifact repository
   +---------------------------------------+         +-----------------------------------+
   | controller image: core + plugins.txt  |         | build artifacts, images, logs     |
   | JCasC YAML, Job DSL seed              |         | (versioned, lifecycle rules)      |
   | Jenkinsfile in every repository       |         +-----------------------------------+
   +-------------------+-------------------+                       ^
                       | build + apply                             |
                       v                                           |
   +-----------------------------------------+     agents     +----+------------------+
   | Controller (0 executors, disposable)    |--------------->| ephemeral agent pods  |
   | JENKINS_HOME on a snapshotted volume:   |                | do all the work       |
   | only build history and queue state      |                +-----------------------+
   +-----------------------------------------+
   Secrets: external secret manager / short-lived identity (see O05)
   Deploys: GitOps controller in the cluster (see O07), break-glass path beside it
```

With this split, losing the controller volume loses recent build history, which is inconvenient, and nothing else.

### Diagnosis

In order, on the dead controller:

```bash
# 1. Confirm the cause: blocks or inodes?
df -h  /var/jenkins_home
df -i  /var/jenkins_home          # IUse% at 100% is a different fix (many small files)

# 2. What is using the space? (stay on one filesystem, top 20)
du -x --max-depth=2 /var/jenkins_home | sort -n | tail -20
# Typical when the hypothesis is right: jobs/ is >90%, dominated by a handful of jobs

# 3. Which jobs? Size of builds/ per job
find /var/jenkins_home/jobs -type d -name builds -prune -exec du -s {} + | sort -n | tail -20

# 4. Why did it not restart? Read the start-up log
journalctl -u jenkins --since "-2h" | grep -iE "SEVERE|No space left|Failed to load|Unable to read"
# e.g. "java.io.IOException: No space left on device"
#      "hudson.util.HudsonFailedToLoad" / "Unable to read /var/jenkins_home/config.xml"

# 5. Find files truncated by the full disk
find /var/jenkins_home -maxdepth 4 -name '*.xml' -size 0
find /var/jenkins_home/jobs -name config.xml -size 0 | wc -l
```

Then scope the loss before touching anything: take a volume snapshot of the broken disk first (it is evidence and a fallback), list which jobs have a `Jenkinsfile` in a repository (recoverable from Git) and which only have a `config.xml` (recoverable only from the backup or by hand), and check that `secrets/` and `credentials.xml` are intact. If `secrets/` is damaged, every stored credential is unreadable and must be re-entered or restored together with the matching `secrets/` directory.

### Fix

**Immediate recovery (target: controller up within the hour).**

```bash
# Snapshot first, then free space without losing job definitions.
# Delete old build records (logs + archives), never jobs/*/config.xml.
find /var/jenkins_home/jobs -path '*/builds/*' -maxdepth 6 -type d -name archive -mtime +14 -exec rm -rf {} +
find /var/jenkins_home/jobs -path '*/builds/*' -name log -size +200M -mtime +7 -delete

# Restore zero-length XML from the old backup, file by file (do not overlay the whole backup:
# that would roll three weeks of good configuration back).
for f in $(find /var/jenkins_home -name '*.xml' -size 0); do
  b="/backup/jenkins_home/${f#/var/jenkins_home/}"
  [ -s "$b" ] && cp -p "$b" "$f" || echo "NO BACKUP: $f"
done
```

Start the controller in quiet mode so 200 queued builds do not refill the disk before discard policies exist (the `quietDown` CLI command or `/quietDown` endpoint puts it in that state once it is up), apply a global build discarder, then release the queue. The production hotfix does not wait for any of this: it goes through the break-glass path (follow-up 5), improvised this once and documented afterwards.

**Durable design.** The controller is an image plus YAML.

```dockerfile
# Controller image: core version and every plugin version are pinned in Git.
ARG JENKINS_VERSION            # an explicit LTS version, never "lts" or "latest"
FROM jenkins/jenkins:${JENKINS_VERSION}
COPY plugins.txt /usr/share/jenkins/ref/plugins.txt
RUN jenkins-plugin-cli --plugin-file /usr/share/jenkins/ref/plugins.txt
ENV JAVA_OPTS="-Djenkins.install.runSetupWizard=false"
ENV CASC_JENKINS_CONFIG=/var/jenkins_config/
COPY casc/ /var/jenkins_config/
```

```yaml
# casc/jenkins.yaml  (Configuration as Code plugin; export your live config from
# Manage Jenkins > Configuration as Code to confirm exact keys for your plugin versions)
jenkins:
  numExecutors: 0            # nothing builds on the controller
  mode: EXCLUSIVE
  systemMessage: "Configured from Git. UI changes are overwritten on restart."
unclassified:
  location:
    url: "https://ci-payments.example.com/"
  buildDiscarders:           # global build discarder; verify key names with an export
    configuredBuildDiscarders:
      - "jobBuildDiscarder"
      - simpleBuildDiscarder:
          discarder:
            logRotator:
              daysToKeepStr: "30"
              numToKeepStr: "50"
              artifactDaysToKeepStr: "7"
              artifactNumToKeepStr: "5"
credentials:
  system:
    domainCredentials:
      - credentials:
          - string:
              scope: GLOBAL
              id: "sonar-token"
              secret: "${SONAR_TOKEN}"     # resolved from a secret source at start-up, never in Git
jobs:                          # requires the Job DSL plugin
  - script: |
      organizationFolder('payments') {
        organizations {
          github {
            repoOwner('acme-payments')
            credentialsId('github-app-payments')
          }
        }
      }
```

Every job is then discovered from repositories by the organisation folder; nobody creates jobs in the UI, and the "Configure" permission is removed from ordinary users so hand-made jobs cannot reappear. Each pipeline bounds itself as well:

```groovy
pipeline {
  agent none
  options {
    buildDiscarder(logRotator(numToKeepStr: '30', artifactNumToKeepStr: '5'))
    timeout(time: 30, unit: 'MINUTES')
  }
  stages { /* ... */ }
}
```

Artifacts go to the artifact repository or to object storage through the Artifact Manager on S3 plugin, so `archiveArtifacts` and `stash` no longer write to the controller disk. `JENKINS_HOME` sits on a volume with scheduled snapshots (hourly, 7 days kept); `secrets/` is backed up separately to a secret store, because a backup that contains both `credentials.xml` and `secrets/` is equivalent to plaintext credentials.

Disk alerts, as Datadog monitors on the controller host (the forecast form catches growth days ahead; verify the function arguments in the monitor editor):

```
avg(last_10m):max:system.disk.in_use{role:jenkins-controller,device_label:jenkins_home} > 0.8
max(next_1w):forecast(max:system.disk.in_use{role:jenkins-controller}, 'linear', 1) >= 0.9
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fast rebuild (image + JCasC + pipelines as code + external artifacts) | RTO of minutes without any clustering; also makes upgrades testable (O08) | Running builds are lost on controller failure; discipline to forbid UI changes | Default for open-source Jenkins |
| Active–passive with shared or replicated `JENKINS_HOME` | Faster failover of history and queue | Shared-filesystem latency on every step write; only one controller may be active or the directory is corrupted; failover still restarts in-flight controller-side steps | When build history must survive and an operator exists to own failover |
| Commercial active/active (CloudBees CI HA) | Controller replicas behind a load balancer, rolling restarts | Licence, shared storage, constraints on plugins and build types (check vendor documentation) | Regulated shops that already pay for the vendor |
| Several smaller controllers | Limits blast radius; independent upgrade schedules | More instances to patch; needs the rebuild automation first | Above a few hundred jobs or when one tenant can starve others |
| Restore from backup only | Cheap | RPO equals backup age (here: three weeks), restore is slow and rarely tested | Never as the only plan |

### How the fix itself can fail

- **Configuration drift.** Someone changes a setting in the UI; the next restart silently reverts it, or worse, the YAML is never updated and a rebuild loses it. Guardrail: nightly job exports live configuration and diffs it against Git; drift is a ticket.
- **JCasC fails to apply after a plugin upgrade** (a renamed key) and the controller refuses to start. Guardrail: the controller image is started in CI against the YAML before promotion (O08).
- **Secrets not reproducible.** The image and YAML rebuild, but credentials came from a `secrets/` directory that is gone. Guardrail: credentials are injected from an external secret manager at start-up, or agents use short-lived identity (O05).
- **Aggressive discarders delete evidence.** Deploy logs needed for audit are gone after 30 days. Guardrail: ship console logs to the central log platform and keep deploy records in the deploy system, not in Jenkins.
- **Break-glass path rots or is abused.** Guardrail: quarterly drill, every use raises an alert and requires a ticket reference and two people.
- **Organisation-folder scan storms.** A rebuilt controller rescans thousands of repositories and hits the source-control API rate limit. Guardrail: authenticate as a GitHub App, use webhooks rather than periodic scans, stagger folders.

### Follow-ups

**1.** *What state lives on the controller, and what should not?*
Today: global configuration, job definitions, build history and console logs, archived artifacts and stashes, fingerprints, credentials and their encryption keys, plugin binaries, the build queue, running pipelines' program state, user records and API tokens. What should remain is only what Jenkins cannot externalise: the queue, in-flight pipeline state, and recent build records. Everything else has a better home. Job definitions and global configuration belong in Git (JCasC, `Jenkinsfile`, Job DSL). Plugins belong in the image. Artifacts belong in an artifact repository or object store with lifecycle rules. Logs are also forwarded to the log platform. Credentials should shrink towards zero through federation, with the remainder supplied from a secret manager. Workspaces never belong on the controller, which is what `numExecutors: 0` enforces; it also removes the security problem that a build on the built-in node has the controller process's file access.

**2.** *What availability options exist for a Jenkins controller, and what are their limits?*
Three. (a) Fast rebuild: no redundancy, but recovery in minutes; in-flight builds fail or resume depending on durability (O07). (b) Active–passive: a standby that mounts the same `JENKINS_HOME` (shared file system or replicated block device) and starts when the primary dies. Limits: two controllers must never write the same directory, so fencing is required; start-up of a large instance takes minutes because all job and build metadata is loaded; network file systems slow every pipeline step. (c) Commercial active/active from CloudBees, which the open-source project does not offer. None of these makes a controller upgrade invisible, and none protects against the logical failures that actually happened here (a full disk, a bad plugin, corrupted configuration): a replicated directory replicates the corruption. That is why rebuildability is the foundation and replication is optional.

**3.** *How do you make the controller rebuildable from source?*
Four artefacts in one repository: a Dockerfile pinning the core version; `plugins.txt` pinning every plugin including transitive ones; JCasC YAML for all global settings, clouds, shared libraries and credential references; and a seed (organisation folders or Job DSL) that discovers pipelines from repositories. A pipeline builds the image, boots it, checks that it comes up with zero JCasC errors, runs smoke pipelines, then promotes it. The proof is a drill: create a new controller from nothing, point it at an empty volume, and time how long until a real repository builds. Anything that had to be done by hand is a bug in the automation.

**4.** *How do you split one large controller, and by what boundary?*
By organisational unit and trust level, not by technology. A controller per business unit or product group (50–100 engineers each) follows the lines along which credentials, change windows and plugin needs already differ. Deploy-to-production pipelines get their own small controller with a minimal plugin set and tighter access; it is the one that must be up during an incident and the one whose compromise is most costly. Splitting by language or by job type is worse because one team then depends on several controllers. Shared concerns (agent images, shared library, JCasC base) stay common through a base image and layered YAML. The practical order: make one controller reproducible, then stamp out copies; splitting before that multiplies hand-maintained snowflakes.

**5.** *What is the break-glass path for deploying a fix when CI is down?*
A documented, rehearsed, audited procedure with these properties: it uses the same build script the pipeline uses (`./ci/build.sh` in a pinned builder container), so a second engineer can produce the same image on a hardened build host; the image is pushed to the same registry and signed; deployment is a commit to the desired-state repository or a direct, role-gated command, performed with an emergency role that requires two people and expires in an hour; and every use pages the platform team and opens a review. If deployment is already pull-based (a GitOps controller reconciling a repository, see O07), CI being down only blocks building, and the break-glass path reduces to "build elsewhere, commit the new digest". What I would not do is keep a standing personal credential with production access "just in case".

### What a weak answer misses

- Replication is not the answer to a logical failure: a full disk or a corrupt `config.xml` is faithfully replicated to the standby.
- A backup that has never been restored is a hope; the three-week gap was discoverable by a monthly drill.
- Hand-configured jobs are data loss waiting to happen; pipelines as code is a recovery property, not a style preference.
- Backing up `credentials.xml` without `secrets/` yields unusable credentials; backing them up together yields plaintext-equivalent ones.
- The production hotfix should never have depended on the general-purpose CI controller.

Related: O05 (credentials and federation), O06 (elastic agents), O07 (deploys that survive restarts, GitOps), O08 (upgrades and plugin surface), O12 (rollback under pressure), O38 (incident command).

---

## O02 — A 45-minute pipeline

### The 60-second answer

Forty-five minutes is a queueing problem as much as a speed problem: it sets the batch size developers choose and caps what the merge queue can land. I would measure first (per-stage timing, per-test timing, cache hit rates), then attack in order of yield: split the 22 minutes of serial tests across shards balanced by historical timing; stop re-downloading by putting a repository-manager proxy and a remote build cache next to the agents; build the image from cached layers; and restructure the graph so the scan and the image build run alongside tests instead of after them. The arithmetic gets the critical path to about nine minutes. Then I keep it there with a published budget (p95 under ten minutes on pull requests), an alert when it is breached, per-test time limits, and a rule that slow suites move to a post-merge pipeline with a named owner rather than quietly lengthening the pre-merge path.

### Mechanism from first principles

The pipeline is a dependency graph, but it is being executed as a list:

```
today (serial, 45 min):
 checkout+deps 6 | compile 9 | tests 22 ...................... | image 5 | scan 3

target (critical path about 9 min):
 checkout+deps 1 | compile 3 | tests shard 1..6   (about 5 each)      |
                             | image 1.5 | scan 3                     |
                             | static analysis (non-blocking, O18)    |
```

Three laws explain where the time goes and how far it can fall.

**Amdahl's law.** Parallelism only shrinks the parallelisable part. Tests are 22 of 45 minutes (49%). Six shards with perfect balance give 22 / 6 = 3.7 minutes; add about 1 minute per shard for agent start, checkout or unstash and Java Virtual Machine (JVM) start, and about 10% imbalance: roughly 5 minutes. Adding more shards hits diminishing returns because the fixed minute per shard does not shrink: 12 shards would give 1.8 + 1 = 2.8 minutes at double the compute.

**Work that should not be repeated.** "20% of the time is re-downloading" is 9 minutes of 45: dependency archives in the checkout stage, base image layers in the image stage, the scanner's vulnerability database in the scan stage. An ephemeral agent starts with an empty disk, so every byte comes over the network, and public registries rate-limit and vary in latency. A proxy on the same network turns a multi-minute internet download into seconds of local transfer, and a content-addressed build cache turns "compile 9 minutes" into "fetch the outputs of the modules whose inputs did not change".

**Queueing.** A serial merge queue that needs a 45-minute run per merge lands at most 480 / 45 = 10.7 changes in an eight-hour day. That is why it backs up every afternoon and why developers batch. At 9 minutes it lands 53; batching becomes unnecessary, changes get smaller, and failures get easier to attribute. The speed-up compounds through behaviour.

How a remote build cache works (Gradle is the example; Bazel and others follow the same idea): each task's cache key is a hash of its inputs (source files, classpath, compiler arguments, tool version). If the key exists in the cache, outputs are downloaded instead of produced. Correctness therefore depends on tasks declaring all their inputs; an undeclared input (an environment variable, the current date, an absolute path) produces either needless misses or, worse, wrong hits.

### Diagnosis

Measure before changing anything, at three levels.

```bash
# 1. Stage timings for the last 50 builds (Pipeline REST API, provided by the Pipeline: REST API plugin)
curl -s -u "$USER:$TOKEN" \
  "https://ci.example.com/job/orders/job/main/wfapi/runs?fullStages=true" \
  | jq -r '.[] | .stages[] | [.name, (.durationMillis/1000|floor), (.pauseDurationMillis/1000|floor)] | @tsv' \
  | sort | awk '{s[$1]+=$2; n[$1]++} END {for (k in s) printf "%-28s avg %4ds\n", k, s[k]/n[k]}'

# 2. Inside the build tool: what is slow and what was cached
./gradlew build --profile                  # HTML report: configuration, resolution, per-task time
./gradlew build --build-cache --info | grep -E "FROM-CACHE|Build cache key|executed"
mvn -B verify -Dorg.slf4j.simpleLogger.showDateTime=true     # timestamps per plugin execution

# 3. Per-test timing from JUnit XML (the top 20 classes usually hold half the time)
grep -h '<testsuite ' build/test-results/test/*.xml \
  | sed -E 's/.* name="([^"]+)".* time="([^"]+)".*/\2 \1/' | sort -rn | head -20
```

What the output looks like when the hypotheses hold: "Download https://repo.maven.apache.org/..." lines on every build (no proxy or no cache); zero `FROM-CACHE` tasks on a build that changed one file (cache off or keys unstable); `pauseDurationMillis` large (the pipeline is waiting for an agent or an approval, not working); a long-tailed test distribution in which 5% of classes account for 50% of the time (those are integration tests in the unit-test stage). Also separate queue time from run time: a pipeline that waits 8 minutes for an agent is O06's problem, not this one.

### Fix

**Immediate (days):** proxy dependencies through a repository manager (Nexus or Artifactory) and pull base images through a registry mirror; run tests in parallel within the agent; run scan and image build in parallel with tests.

**Durable:** the pipeline below. The compile stage produces outputs once; test shards reuse them.

```groovy
pipeline {
  agent none
  options {
    timeout(time: 15, unit: 'MINUTES')          // the budget, enforced
    buildDiscarder(logRotator(numToKeepStr: '30'))
    durabilityHint('PERFORMANCE_OPTIMIZED')     // build/test pipeline: fewer controller disk writes
  }
  stages {
    stage('Compile') {
      agent { label 'build-pod' }
      steps {
        checkout scmGit(branches: scm.branches, userRemoteConfigs: scm.userRemoteConfigs,
                        extensions: [cloneOption(shallow: true, depth: 50, noTags: true)])
        sh './gradlew --build-cache --parallel assemble testClasses'
        stash name: 'workspace', includes: '**', excludes: '.git/**'
      }
    }
    stage('Verify') {
      failFast true
      parallel {
        stage('Tests') {
          agent none
          steps {
            script {
              def splits = splitTests parallelism: count(6), generateInclusions: true
              def shards = [:]
              for (int i = 0; i < splits.size(); i++) {
                def split = splits[i]
                def n = i
                shards["tests-${n}"] = {
                  node('build-pod') {
                    unstash 'workspace'
                    writeFile file: 'shard.txt', text: split.list.join('\n')
                    // ci/run-tests.sh turns the list into the build tool's include or exclude filter
                    sh "./ci/run-tests.sh ${split.includes ? '--include' : '--exclude'} shard.txt"
                    junit 'build/test-results/**/*.xml'
                  }
                }
              }
              parallel shards
            }
          }
        }
        stage('Image and scan') {
          agent { label 'image-pod' }
          steps {
            unstash 'workspace'
            sh './ci/build-image.sh "$GIT_COMMIT"'   // BuildKit with registry cache, see below
            sh './ci/scan-image.sh  "$GIT_COMMIT"'   // scanner DB served from an internal mirror
          }
        }
      }
    }
  }
}
```

`splitTests` comes from the Parallel Test Executor plugin: it reads the previous build's JUnit timings and returns roughly equal-duration buckets (with `generateInclusions: true`, each bucket has a boolean `includes` and a `list` of patterns). The `junit` step in each shard is what feeds the next build's split, and `stash` should go to external storage (O01) for large workspaces; if the workspace is large, re-checkout plus remote-cache restore in each shard is faster than stashing.

Build cache and in-agent parallelism:

```groovy
// settings.gradle
buildCache {
  local { enabled = true }
  remote(HttpBuildCache) {
    url = 'https://gradle-cache.internal.example.com/cache/'
    // Only trusted main-branch builds write; pull requests read. Prevents cache poisoning.
    push = System.getenv('CI') == 'true' && System.getenv('BRANCH_NAME') == 'main'
    credentials {
      username = System.getenv('GRADLE_CACHE_USER')
      password = System.getenv('GRADLE_CACHE_PASSWORD')
    }
  }
}

// build.gradle
tasks.withType(Test).configureEach {
  useJUnitPlatform()
  maxParallelForks = Runtime.runtime.availableProcessors().intdiv(2) ?: 1
}
```

```properties
# gradle.properties
org.gradle.caching=true
org.gradle.parallel=true
```

Image build with a registry-backed layer cache, ordered so that dependencies form a layer that changes rarely:

```bash
docker buildx build \
  --cache-from type=registry,ref=registry.example.com/orders:buildcache \
  --cache-to   type=registry,ref=registry.example.com/orders:buildcache,mode=max \
  --tag registry.example.com/orders:"$1" --push .
```

For a plain Java service, Jib builds the image without a daemon or a Dockerfile and only re-uploads the application layer, which typically takes the 5-minute stage under one minute.

Budget: 1 (checkout, dependencies from proxy) + 3 (compile with cache) + max(5 tests, 1.5 image + 3 scan) = about 9 minutes.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Forks inside one agent (`maxParallelForks`) | 2–4× on tests with no pipeline change | Needs bigger agents; tests sharing ports, files or a database collide | First step, always |
| Shards across agents, split by timing | Near-linear until fixed overhead dominates | More compute, per-shard start-up, result aggregation, first run has no timings | When tests exceed about 10 minutes on one agent |
| Remote build cache | Skips unchanged compilation and tests | Operate a cache service; wrong hits if inputs are undeclared; poisoning risk | Multi-module builds |
| Repository-manager proxy | Removes internet downloads; also gives supply-chain control | One more service; must be highly available or builds stop | Always |
| Persistent volume cache on agents | Fast local dependency cache | Concurrency corruption if shared read-write; stale content; ties agents to zones | Read-only, periodically re-seeded |
| Test impact analysis (run only affected tests) | Largest reduction | Risk of missing tests through wrong dependency mapping | Monorepos, with the full suite post-merge |
| Move suites post-merge | Shorter pre-merge path | Failures found after merge; needs ownership and fast revert | End-to-end and long integration suites |

### How the fix itself can fail

- **Cache poisoning.** A pull-request build writes a malicious or broken output under a valid key and main-branch builds consume it. Guardrail: only trusted branch builds push; pull requests read only; release builds run with the cache disabled or verified.
- **Wrong cache hits.** A task with an undeclared input passes with stale outputs. Guardrail: a weekly clean, uncached build compared against the cached one; treat any difference as a build bug.
- **Order-dependent tests** start failing once sharded (O03). Guardrail: randomise order before sharding to flush them out.
- **Unbalanced shards** after a slow test is added: one shard takes 12 minutes. Guardrail: alert on shard-duration spread; the split recomputes from last timings.
- **Shared resources**: six shards hitting one shared test database interfere. Guardrail: per-shard ephemeral dependencies (containers) or schema-per-shard.
- **Cost.** Six shards plus a parallel image agent use more agent-minutes even though wall-clock fell. Guardrail: track cost per build next to duration.
- **Shallow clone** breaks tools that need history (blame-based analysis, `git describe`). Guardrail: full clone only in the stage that needs it.

### Follow-ups

**1.** *Where do you start, and how do you measure?*
With a breakdown, not a guess: stage durations over the last few hundred builds (median and p95), queue time separated from run time, the build tool's own profile, per-test timings, and cache hit rate. I publish them on a dashboard per repository so the baseline is agreed. Then rank by minutes saved per unit of effort: here tests (22 minutes, parallelisable), downloads (9 minutes, removable), compile (9 minutes, cacheable), image (5 minutes, cacheable). I would also measure the cost that matters to the business: time from push to merge and merge-queue length by hour, because that is what the 45 minutes actually damages.

**2.** *How do you parallelise tests safely?*
Safety means tests are independent: no shared mutable state, no fixed ports, no dependence on order or on another test's leftovers. Steps: run the suite in random order and repeatedly to find order dependence; give each fork its own resources (random ports, a temporary directory, a database schema or container per fork); then split. Split by historical duration, not by count or by package, because test times are heavy-tailed. Keep the split deterministic for a given commit so a failure is reproducible, and print the shard's test list in the log. Aggregate JUnit results from all shards so "which tests ran" is auditable and a test missing from every shard is detected.

**3.** *What do you cache on ephemeral agents, and what are the risks of caching?*
Cache things that are content-addressed and immutable: dependency archives (through a proxy, plus an optional read-only seeded volume), build outputs keyed by input hash, container layers, tool distributions and scanner databases. Do not cache mutable workspaces between unrelated builds. Risks: poisoning (untrusted writers), staleness (snapshot dependencies, mutable tags), concurrency corruption (many agents writing one directory; a build tool's local repository is not designed for that unless it has explicit locking), non-hermetic keys giving wrong hits, and a cache outage becoming a build outage. Controls: trusted-writer policy, checksum verification of dependencies, immutable keys, read-only mounts, time-to-live, and builds that degrade to "slow but correct" when the cache is down.

**4.** *Which checks belong before merge and which after?*
Before merge: anything fast and deterministic that protects the main branch from being broken for everyone: compile, unit and component tests, lint, secret scan, a dependency-vulnerability check against cached data, and contract tests. After merge (on main, per commit or batched): long integration and end-to-end suites, performance tests, full static analysis and image scans against fresh data, mutation testing. The condition for moving something post-merge is that a failure has an owner, raises a visible signal within the hour, and that reverting is cheap. Deployment gates then consume post-merge results: an artifact is promoted only if its post-merge suite passed.

**5.** *How do you stop the pipeline from slowing down again?*
Make the duration a service-level objective for the pipeline: p95 on pull requests under 10 minutes, measured weekly, owned by the team. Enforce it mechanically: a pipeline `timeout` slightly above the budget, a per-test timeout, a check that fails when a new test exceeds a threshold (say 5 seconds in the unit stage), and an alert on the trend. If the pipeline emits its duration as a custom distribution metric, the Datadog monitor is of the form `percentile(last_1d):p95:ci.pipeline.duration{branch:pr,repo:orders} > 600` (a custom metric name; verify percentile-monitor syntax in the editor). Review the top ten slowest tests monthly, and keep cache hit rate on the dashboard, because a silent drop in hit rate is the usual cause of regression.

### What a weak answer misses

- Parallelism without independence converts a slow pipeline into a flaky one.
- The gain is bounded by the fixed overhead per shard and by the non-parallel stages; do the arithmetic before promising a number.
- Caches are a trust boundary: who may write determines whether a pull request can alter a release build.
- Pipeline duration regresses by default; without a budget and an alert the 45 minutes returns within a year.
- The real cost is batching and merge-queue throughput, not the individual wait.

Related: O03 (flaky tests exposed by parallelism), O06 (agent start-up and cache warmth), O18 (static analysis off the critical path), O14 (batch size and risk), O20 (dependency proxy as supply-chain control).

---

## O03 — Thirty per cent of builds fail and pass on retry

### The 60-second answer

A 30% red rate that clears on retry means the build result has stopped carrying information, and the proof is that a real concurrency bug hid in the noise for three weeks. Blanket automatic retry makes that worse: it makes the noise invisible and the real bug invisible with it. The programme I would run has four parts. Measure: a test is flaky when it both passes and fails on the same commit, so record every test result with commit, attempt and outcome and compute a flake rate per test. Contain: quarantine the worst offenders out of the blocking path, each with an owner, a ticket and an expiry, while still running them. Signal: allow a bounded rerun of failed tests only where every "passed on retry" is recorded and reported as a flaky outcome, never as a pass. Fix: attack the systemic causes (shared state, time, ordering, asynchronous waits, starved agents) and treat every flaky test as a possible product race until shown otherwise. Report the trend weekly per team, with a target such as fewer than 2% of main-branch builds failing for non-code reasons.

### Mechanism from first principles

**Why a few slightly flaky tests ruin a whole build.** A build passes only if every test passes. If test `i` fails spuriously with probability `p_i`, independent of the others:

```
P(build green) = (1 - p_1)(1 - p_2)...(1 - p_n)
```

A 30% red rate does not need bad tests. Twenty tests that each flake 1.8% of the time give 0.982^20 = 0.70. Equally, 5,000 tests that each flake 0.007% of the time give the same 0.70. The first shape is fixable in a sprint (find the twenty); the second is an environment problem (starved agents, a shared database). Which shape you have is the first thing to establish.

**What manual retry costs.** With a 70% pass rate the expected number of runs per green build is 1 / 0.7 = 1.43, so 43% extra compute and, at 45 minutes or even 9 minutes per run, a large tax on every merge. The larger cost is behavioural: once "retry" is the reflex, a failure is no longer read.

**What automatic retry does to a real bug.** Suppose the concurrency bug makes a test fail 10% of the time. With "retry three times" (four attempts), the test is reported failed only when all four fail: 0.1^4 = 0.0001, once in 10,000 builds. The bug is now undetectable in the pipeline while still corrupting one in ten of whatever it affects in production. Retry is a filter that removes intermittent signals, and real races are intermittent signals.

**Why detection needs many runs.** To observe at least one failure of a test with flake rate `p` with 95% confidence you need `n >= ln(0.05) / ln(1 - p)` runs: for p = 1%, about 298 runs; for p = 5%, about 59. A nightly "run the suite 20 times" job finds a 1% test with probability 1 − 0.99^20 = 18% per night. So detection must also mine ordinary build history, where thousands of runs per week already exist.

**The definition that makes it objective.** Same code, different outcome:

```
commit abc123   build 1041   OrderSagaTest.compensatesOnTimeout   FAILED
commit abc123   build 1042   OrderSagaTest.compensatesOnTimeout   PASSED     -> flaky by definition
commit abc123   build 1041   attempt 1 FAILED, attempt 2 PASSED (same JVM)   -> flaky, weaker evidence
```

A rerun in the same process can hide state-dependent flakes (the state has changed) and is weaker evidence than a rerun in a fresh process. Google's published numbers set expectations: about 1.5% of all test runs reported a flaky result, and about 84% of observed pass-to-fail transitions involved a flaky test; the same post reports that almost 16% of tests showed some flakiness (I confirmed the first two figures against the Google Testing Blog post of May 2016; verify the third before quoting it).

### Diagnosis

1. **Establish the shape.** Export JUnit results for the last few weeks into a table (build, commit, test, attempt, status, duration, agent) and rank tests.

```sql
-- Flake rate per test from reruns of the same commit (PostgreSQL)
WITH per_commit AS (
  SELECT test_id, commit_sha,
         bool_or(status = 'PASSED') AS ever_passed,
         bool_or(status = 'FAILED') AS ever_failed,
         count(*)                   AS runs
  FROM   test_result
  WHERE  branch = 'main' AND finished_at > now() - interval '28 days'
  GROUP  BY test_id, commit_sha
)
SELECT test_id,
       count(*) FILTER (WHERE ever_passed AND ever_failed)           AS flaky_commits,
       count(*)                                                      AS commits_run,
       round(100.0 * count(*) FILTER (WHERE ever_passed AND ever_failed) / count(*), 2) AS flaky_pct
FROM   per_commit
GROUP  BY test_id
HAVING count(*) FILTER (WHERE ever_passed AND ever_failed) > 0
ORDER  BY flaky_commits DESC
LIMIT  50;
```

When the "few bad tests" hypothesis is right, the top 20 rows account for most red builds. When the list is long and flat, group failures by agent, node, time of day and failure message instead: a cluster on particular nodes or at peak points at infrastructure (CPU throttling, a shared service).

2. **Classify failure messages.** Timeouts and "connection refused" suggest environment and asynchronous waits; assertion mismatches on data suggest shared state or ordering; `ConcurrentModificationException`, deadlock dumps or wrong counts suggest real races.

3. **Reproduce deliberately.**

```bash
# Random order with a recorded seed (JUnit 5 configuration parameters)
./gradlew test \
  -Djunit.jupiter.testclass.order.default='org.junit.jupiter.api.ClassOrderer$Random' \
  -Djunit.jupiter.testmethod.order.default='org.junit.jupiter.api.MethodOrderer$Random' \
  -Djunit.jupiter.execution.order.random.seed=424242
# (system properties must be forwarded to the test JVM by the build script)

# Run one suspect 200 times under CPU pressure; count failures
for i in $(seq 1 200); do
  taskset -c 0 ./gradlew test --tests 'com.example.OrderSagaTest' --rerun-tasks -q || echo FAIL
done | grep -c FAIL
```

A test that fails only when pinned to one core, or only in a particular order, has told you its cause.

4. **Check the agents.** Container CPU throttling counters and memory pressure during failing builds; tests with 1-second timeouts fail on a throttled container regardless of the code.

### Fix

**Immediate (this week).** Reject the "retry three times" proposal as stated. Quarantine the top offenders from the query above, which typically removes most of the 30%. Turn on bounded, reported reruns. Stop the bleeding of trust: the main-branch build must be green for real reasons within days.

Quarantine with JUnit 5 tags, enforced by the build:

```java
@Tag("quarantined")   // FLAKY-1432, owner: orders-team, expires: 2026-12-14
@Test
void compensatesOnTimeout() { /* ... */ }
```

```groovy
// build.gradle
plugins {
  id 'org.gradle.test-retry' version '1.6.2'   // pin the current release
}

tasks.named('test', Test) {
  useJUnitPlatform { excludeTags 'quarantined' }
  retry {
    maxRetries = 1                 // one rerun, in order to classify, not to pass
    maxFailures = 10               // many failures means a real break: do not retry
    failOnPassedAfterRetry = false // build passes, but the outcome is recorded as flaky
  }
}

tasks.register('quarantinedTest', Test) {
  useJUnitPlatform { includeTags 'quarantined' }
  ignoreFailures = true            // runs on every main build, never blocks, results still published
}
```

With Maven the equivalent is Surefire's `-Dsurefire.rerunFailingTestsCount=1`, which writes flaky outcomes into the XML report as separate elements so the reporting layer can count them.

A scheduled detection pipeline, independent of developer builds:

```groovy
pipeline {
  agent { label 'build-pod' }
  triggers { cron('H 1 * * *') }
  options { timeout(time: 3, unit: 'HOURS') }
  stages {
    stage('Hunt') {
      steps {
        sh '''
          for i in $(seq 1 20); do
            ./gradlew test quarantinedTest --rerun-tasks -PnoRetry \
              -Dorder.seed=$RANDOM || true
            ./ci/publish-test-results.sh --run "$i" --commit "$GIT_COMMIT"
          done
        '''
      }
    }
  }
}
```

**Durable.** Fix causes by class, not test by test:

| Cause | Typical symptom | Systemic fix |
|---|---|---|
| Shared mutable state, order dependence | Passes alone, fails in suite or in another order | Fresh fixtures per test, no static state, random order in CI |
| Time | Fails near midnight, month end, or on slow agents | Inject `java.time.Clock`; no `Thread.sleep` as synchronisation |
| Asynchronous waits | "expected 1 but was 0" on slow runs | Poll for the condition with a deadline (Awaitility) rather than sleeping |
| Real concurrency bug | Rare wrong result, deadlock | Treat as a product defect; stress test, fix the code |
| External services, network | Timeouts, 503 | Hermetic dependencies (containers, fakes); no internet in unit stages |
| Resource collisions | "Address already in use", duplicate key | Random ports, unique data per test, schema per fork |
| Unordered collections, randomness | Different element order | Assert on sets; fixed, logged seeds |
| Starved agents | Fails on specific nodes or at peak | Right-size requests (O06); timeouts scaled to environment |

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| No retries at all | Every intermittent failure is seen | Red builds for known flakes; retry-clicking returns | Small, healthy suites |
| One recorded rerun of failed tests | Unblocks merges and produces flake data | Can mask a low-rate real bug unless flaky outcomes are reviewed | Default, with reporting and a cap on failures |
| Blanket retry ×3 at build or stage level | Green dashboard | Hides races, multiplies compute, destroys signal | Never for tests; acceptable for infrastructure steps (artifact download) |
| Quarantine | Restores trust in the blocking suite immediately | Coverage hole while quarantined; can become a graveyard | Any test above a flake threshold, with expiry |
| Delete the test | Removes noise permanently | Loses whatever it protected | Tests nobody can explain or own after expiry |
| Dedicated flake-hunting runs | Finds low-rate flakes before developers do | Compute | Suites over a few thousand tests |

### How the fix itself can fail

- **Quarantine becomes permanent.** Guardrail: expiry enforced by a check that fails the build when a quarantined test is past its date; a per-team cap (for example 1% of tests); weekly report to the team lead.
- **The rerun masks a real bug again.** Guardrail: flaky outcomes on tests tagged as concurrency-sensitive, or any new flake on a recently changed area, open a ticket automatically; a test that goes from never flaky to flaky is treated as a regression of the commit that introduced it.
- **Coverage loss.** The quarantined test was the only one covering a payment path. Guardrail: quarantine requires stating what is uncovered, and critical-path tests get a fix deadline in days, not weeks.
- **Metric gaming.** Teams delete tests or wrap assertions in retries inside the test. Guardrail: review deletions; track test count and escaped defects next to flake rate (O21).
- **Detection data is wrong.** Infrastructure failures (agent lost) are counted as test flakes. Guardrail: classify build failures by cause (test, infrastructure, compilation) before attributing.

### Follow-ups

**1.** *How do you identify flaky tests objectively?*
By the definition "both outcomes on the same code". Sources, strongest first: reruns of the full suite on an unchanged commit in fresh processes (the nightly hunter); different builds of the same commit (re-triggered builds, merge-queue runs); in-build reruns of failed tests reported as flaky by the build tool; and, with care, history (a test that fails on main and then passes on the next commit that did not touch related code). Each test gets a flake rate with a confidence interval, not a label from someone's memory. The JUnit plugin's test history and plugins such as Flaky Test Handler give a per-job view; for a programme across hundreds of repositories I would put results in a queryable store or use a test-analytics product, because the per-job view cannot rank across the organisation.

**2.** *What does quarantine mean, and what are its rules?*
Quarantine removes a test from the set that can block a merge or a release, without deleting it or ceasing to run it. Rules: only tests above a measured threshold qualify; each has a named owning team, a ticket and an expiry (two weeks is typical); the test keeps running in a non-blocking job so there is evidence when it is fixed; leaving quarantine requires N consecutive passes (for example 100 runs) rather than a claim; at expiry the test is either fixed, rewritten at a lower level, or deleted by an explicit decision; there is a cap per team; and quarantining a test that guards a critical path needs the owner's sign-off because it is an accepted risk.

**3.** *What does automatic retry hide, and when is it acceptable?*
It hides anything intermittent: real races in product code, order dependence, resource leaks, and capacity problems in the test environment. It also hides the growth of flakiness, because the suite stays green while the retry count climbs and the pipeline slows. It is acceptable when all of these hold: the retry is at the level of the single failed test, not the build; the count is small (one); a pass-after-retry is recorded as a distinct outcome and reported; there is a ceiling on failures beyond which nothing is retried; and someone owns the report. Retrying infrastructure steps (network fetches, agent provisioning) is a different matter and is fine with backoff, because those failures say nothing about the code.

**4.** *What are the common root causes of flakiness?*
In rough order of frequency in backend suites: asynchronous waits implemented as sleeps; shared state between tests (static fields, a shared database, files, the system clock or default time zone); order dependence; dependence on real time and dates; external dependencies and the network; resource collisions (ports, temporary files); unordered collection iteration and unseeded randomness; environment starvation (throttled CPU making timeouts fire); and genuine concurrency defects in the product. The last is the reason not to dismiss the others without a look: the same symptom, "fails sometimes", covers both a sloppy test and a data race.

**5.** *How do you assign ownership and keep the rate down?*
Ownership follows code ownership: the test's directory maps to a team through the repository's owners file, and the flaky report files tickets to that team automatically. The platform team owns the measurement, the tooling and environment-caused flakiness, not the individual tests. To keep the rate down: publish flake rate and count of quarantined tests per team weekly; set a target on the main-branch non-code failure rate; add a pre-merge check that runs new or changed tests many times (for example 50) before they are allowed in, since prevention is cheaper than detection; make "new flaky test" attributable to the change that introduced it; and budget time for it, because Google's own observation was that the insertion rate of flaky tests roughly equals the fix rate unless something changes the incentives.

### What a weak answer misses

- A flaky test and a real race have the same symptom; retry cannot tell them apart and suppresses both.
- The arithmetic of many tests: build-level red rates of 30% arise from per-test rates far below what anyone notices individually.
- Quarantine without expiry and continued execution is just deletion with extra steps.
- Environment-caused flakiness (starved agents, shared databases) needs a platform fix; no amount of test-by-test work removes it.
- The outcome that matters is trust: the goal is that a red build is read, not that the dashboard is green.

Related: O02 (parallelism exposes shared state), O06 (resource requests and throttling), O17 (what tests actually verify), O21 (metrics as targets), J-series concurrency questions for the product-side races.

---

## O04 — A shared-library change broke 600 pipelines

### The 60-second answer

Every pipeline loaded the library from the tip of `main`, so a merge was an instant, untested, global production release with no rollback path, because the library's own release pipeline depended on the code it was releasing. I would treat the library as a product with a release process. Consumers reference a version, never a moving development branch: either an immutable tag (`@Library('platform-lib@v1.4.2') _`) or a managed release channel that is only advanced after a bake. Changes are tested at three levels: unit tests with JenkinsPipelineUnit, integration runs of real sample pipelines on a throwaway controller, and canary consumers. Rollout is progressive: platform team, then volunteer repositories, then everyone, with an automatic hold if failure rates rise. The library's interface is small and stable, and the logic lives in versioned command-line tools and container images that can be tested without Jenkins. Adoption of new versions is automated with upgrade pull requests, a support window and visibility of who is behind. The emergency lever, changing the globally configured default version back to the last good tag, must work without running any pipeline.

### Mechanism from first principles

A Jenkins shared library is a Git repository with a fixed layout: `vars/` (global steps such as `buildJavaService`), `src/` (Groovy classes) and `resources/`. A library is registered on the controller (globally or per folder) with a name, a source-control location and a default version. At the start of each build, the `@Library` annotation or the `library` step resolves a version (a branch, tag or commit), checks it out, compiles the Groovy and adds it to the pipeline's classpath.

```
t0   engineer merges change to platform-lib main
t0+  every build that starts resolves "main" -> new commit -> compiles new code
     no deploy step, no bake, no percentage: exposure is 100% of new builds at once
t+3m 600 pipelines have started and failed, including the production hotfix deploy
t+4m revert commit pushed ... but the library's merge pipeline needs platform-lib@main
     to run its checks -> it fails with the same Groovy error -> the revert cannot merge
t+30m someone with admin rights bypasses branch protection and force-merges
```

Three properties made this inevitable.

1. **Resolution at build start with a moving reference.** There is no artefact and no promotion; the branch tip is the release. A cached copy would only delay the same outcome.
2. **Pipeline Groovy fails late.** Pipeline code is transformed for continuation-passing style (CPS) so builds can pause and resume. Many errors are not caught by compilation: a missing method, a non-serialisable local variable, a closure used in a place that the CPS transform does not support, or a method rejected by the script-security sandbox only surface when that line executes inside a real controller. Ordinary Groovy unit tests therefore pass on code that fails in Jenkins.
3. **Self-hosting.** The tool that releases the library depended on the library. A build system that needs itself to fix itself has no recovery path.

Trust is a fourth point: global libraries run outside the Groovy sandbox with the controller's privileges, while folder-level libraries are sandboxed. A global library change is therefore also a privileged code change to the controller and deserves that level of review.

The blast-radius arithmetic: with 600 pipelines and, say, 3,000 builds a day, a broken `main` breaks about two builds a minute from the first second. With a ring rollout where ring 0 is five platform repositories and ring 1 is 30 volunteer repositories (5%), a broken release is seen by at most 35 repositories, and those opted in.

### Diagnosis

During the incident:

```bash
# 1. Confirm a common cause: the same error across unrelated jobs
#    Console log tail of any failed build:
#    "org.jenkinsci.plugins.workflow.cps.CpsCompilationErrorsException: startup failed:"
#    "file:/var/jenkins_home/jobs/.../libs/<hash>/vars/buildJavaService.groovy: 42: unexpected token"
#    or "groovy.lang.MissingMethodException: No signature of method ..."
#    or "java.io.NotSerializableException: java.util.regex.Matcher"

# 2. Which library version did a failed build load? Each build logs the resolved revision:
#    "Loading library platform-lib@main" ... "Checking out Revision 9f3c1ab (refs/remotes/origin/main)"

# 3. What changed?
git -C platform-lib log --oneline -5 origin/main
git -C platform-lib diff 9f3c1ab~1 9f3c1ab --stat
```

For the design work, gather the facts that size the problem:

```bash
# How do consumers reference the library today? (run over a checkout of all repositories)
grep -rhoE "@Library\(['\"][^'\"]+['\"]\)" --include=Jenkinsfile . | sort | uniq -c | sort -rn
#   580 @Library('platform-lib')            <- implicit default version (main)
#    14 @Library('platform-lib@main')
#     6 @Library('platform-lib@v1.2.0')

# Which library steps are used, and how often? This defines the public API and the sample pipelines.
grep -rhoE "\b(buildJavaService|deployService|publishImage|notifyTeam)\b" --include=Jenkinsfile . \
  | sort | uniq -c | sort -rn
```

Also check the controller's library configuration: default version, whether "allow default version to be overridden" is on, whether "load implicitly" is on (which means pipelines get the library without declaring it, so the grep above undercounts).

### Fix

**Immediate mitigation.** Do not wait for a revert to pass a pipeline. Change the library's default version on the controller from `main` to the last known good tag or commit, in the UI or by applying JCasC (Jenkins Configuration as Code). New builds pick it up at once. Then fix `main` at leisure. Create the tag first if none exists: `git tag v1.4.2 <last-good-sha> && git push origin v1.4.2`.

**Durable design.**

Versions and channels:

```
main            development; nothing loads it except the library's own tests
v1.4.2, v1.5.0  immutable tags; semantic versions; breaking change = new major
canary          branch pointer -> newest release candidate (ring 0 and ring 1 consumers)
stable          branch pointer -> release that has baked (default for everyone else)
```

```yaml
# JCasC: global library with a safe default (verify keys with a configuration export)
unclassified:
  globalLibraries:
    libraries:
      - name: "platform-lib"
        defaultVersion: "stable"
        implicit: false
        allowVersionOverride: true
        retriever:
          modernSCM:
            scm:
              git:
                remote: "https://git.example.com/platform/platform-lib.git"
                credentialsId: "git-readonly"
```

Consumers:

```groovy
// Ordinary service: follows the stable channel (declared explicitly, not implicitly)
@Library('platform-lib@stable') _
buildJavaService(service: 'orders', jdk: 21)

// Production deploy pipelines and anything used during incidents: an exact tag,
// upgraded by an automated pull request
@Library('platform-lib@v1.4.2') _
deployService(service: 'orders', environment: 'prod')
```

A thin step: the Groovy only orchestrates; the behaviour is in a pinned tool image.

```groovy
// vars/buildJavaService.groovy
def call(Map cfg = [:]) {
  String tools = cfg.get('toolsImage', 'registry.example.com/platform/ci-tools:3.8.1')
  podTemplate(yaml: libraryResource('pods/build.yaml').replace('__TOOLS__', tools)) {
    node(POD_LABEL) {
      checkout scm
      container('tools') {
        // All real logic is in the CLI: unit-tested, runnable on a laptop, versioned as an image
        sh "platform-ci build --service ${cfg.service} --jdk ${cfg.get('jdk', 21)}"
      }
      junit allowEmptyResults: true, testResults: '**/build/test-results/**/*.xml'
    }
  }
}
```

Unit test with JenkinsPipelineUnit (mocks the Jenkins steps and records the call tree):

```groovy
import com.lesfurets.jenkins.unit.BasePipelineTest
import org.junit.Before
import org.junit.Test

class BuildJavaServiceTest extends BasePipelineTest {
  @Override @Before
  void setUp() {
    super.setUp()
    helper.registerAllowedMethod('podTemplate', [Map, Closure]) { m, c -> c() }
    helper.registerAllowedMethod('container', [String, Closure]) { n, c -> c() }
    helper.registerAllowedMethod('libraryResource', [String]) { 'image: __TOOLS__' }
    helper.registerAllowedMethod('junit', [Map]) { }
    binding.setVariable('POD_LABEL', 'pod-1')
    binding.setVariable('scm', [:])
  }

  @Test
  void passes_service_and_default_jdk_to_the_cli() {
    def step = loadScript('vars/buildJavaService.groovy')
    step.call(service: 'orders')
    assert helper.callStack.any { it.methodName == 'sh' &&
        it.args[0].toString().contains('platform-ci build --service orders --jdk 21') }
    assertJobStatusSuccess()
  }
}
```

Integration test: the library's own pipeline does not load the library. It is a plain `Jenkinsfile` using only built-in steps, which starts a disposable controller from the same image and JCasC as production and runs sample pipelines against the candidate commit:

```groovy
// samples/java-service/Jenkinsfile  (run on the test controller; LIB_REF is a job parameter)
library "platform-lib@${params.LIB_REF}"
buildJavaService(service: 'sample-java')
```

Release: tag, move `canary`, watch, then move `stable`.

```bash
git tag -a v1.5.0 -m "release 1.5.0" && git push origin v1.5.0
git push origin v1.5.0^{commit}:refs/heads/canary          # ring 0 + ring 1
# bake 24 h; promotion gate checks failure rate of canary consumers against the previous week
git push origin v1.5.0^{commit}:refs/heads/stable          # everyone on the channel
# rollback is the same command with the previous tag
git push --force-with-lease origin v1.4.2^{commit}:refs/heads/stable
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Everyone on `main` | Zero adoption effort, instant fixes | Instant, total breakage; no rollback unit | Never |
| Pinned immutable tags | Fully reproducible; change arrives only by a reviewed commit in the consumer | 600 upgrade pull requests per release; long tail on old versions; urgent security fixes are slow to land | Deploy and release pipelines; regulated repositories |
| Managed channel (`stable`) | Central rollout and rollback in one command; no consumer changes | Builds are not reproducible across a channel move; a bad promotion still reaches everyone, later | The majority of build pipelines |
| Commit-SHA pinning | Strongest immutability (tags can be moved) | Unreadable; needs tooling | High-assurance pipelines |
| Templates enforced by the platform (no per-repository pipeline code) | Uniformity, central control | Low flexibility; platform team becomes a bottleneck | Very large, homogeneous estates |
| Logic in CLI tools and images | Testable without Jenkins; portable to another CI system (O08) | A second artefact to version and distribute | Always, for anything beyond orchestration |

### How the fix itself can fail

- **Tags are moved.** Someone force-pushes `v1.4.2`. Guardrail: protected tags in the Git server; high-assurance consumers pin commit SHAs.
- **The channel promotion is itself the new global switch.** A defect that the canary ring does not exercise still reaches everyone when `stable` moves. Guardrail: choose canary consumers to cover every public step and build type; hold promotion automatically if any step has zero canary executions.
- **Version sprawl.** A year later there are 40 versions in use and security fixes must be back-ported. Guardrail: a support policy (current and previous minor), automated upgrade pull requests, and a deprecation warning printed by old versions.
- **Unit tests give false confidence.** JenkinsPipelineUnit mocks steps and does not reproduce CPS or sandbox behaviour. Guardrail: integration samples on a real controller are a required gate, not optional.
- **The tool image becomes the new single point.** A bad `ci-tools:latest` breaks everything. Guardrail: the image tag is pinned inside the library release, never `latest`.
- **Default-version change needs admin access that nobody on call has.** Guardrail: the runbook step is tested in drills, and the JCasC repository has an expedited path.

### Follow-ups

**1.** *How should consumers reference the library?*
Explicitly and by version. Turn off "load implicitly" so that every `Jenkinsfile` states what it loads, which makes usage searchable and upgrades automatable. Give two supported forms: an exact tag for pipelines where reproducibility and incident safety matter (deploys, releases), and the `stable` channel for ordinary builds. The controller's default version is set to `stable`, never to `main`, so a `Jenkinsfile` with no version is still safe. Overriding the version stays allowed, because that is how canary consumers and pull requests against the library test a candidate. Development branches are loadable only by name, by people who choose to.

**2.** *How do you test pipeline code before release?*
Three layers, because each catches different defects. Static: compile the Groovy, lint, and for declarative pipelines validate samples with the controller's declarative linter endpoint. Unit: JenkinsPipelineUnit for each step in `vars/`, asserting the call tree (which steps are called with which arguments, under which conditions); this is fast and catches logic errors. Integration: a disposable controller built from the production image and plugin set, running a matrix of real sample repositories (Java service, library, container image, deploy to a test environment) against the candidate ref; this catches CPS serialisation errors, sandbox rejections, plugin-version incompatibilities and agent-template mistakes, which unit tests cannot. Finally the logic that lives in CLI tools is tested with ordinary test frameworks, which is the cheapest layer and the reason to move logic there.

**3.** *How do you roll out a library change progressively?*
As rings with a bake time and a gate. Ring 0: the platform team's own repositories and the sample pipelines, immediately on tagging. Ring 1: 5% of repositories that opted in and together exercise every public step, on the `canary` channel, for a day. Ring 2: everyone on `stable`. The gate compares the build failure rate and duration of canary consumers against their own previous week and blocks promotion on a regression; promotion and rollback are a single ref update. Changes are also made in expand–contract fashion: add the new parameter or step alongside the old, deprecate with a warning, remove in the next major version. Breaking changes ship only in a major version with an upgrade guide and, ideally, an automated rewrite.

**4.** *How much logic should live in the shared library?*
As little as possible: the library should express the shape of a pipeline (stages, agents, credentials bindings, notifications, gates) and call tools for everything else. Reasons: Groovy in the CPS interpreter is slow, runs on the controller (heavy logic there competes with every other build), fails at run time rather than compile time, is hard to test, cannot be run by a developer locally, and locks the organisation into Jenkins. A CLI in a versioned container has none of those problems. A rule of thumb I use: if a step contains a loop, string parsing, an HTTP call or more than a screenful of Groovy, it belongs in the tool.

**5.** *How do you get 600 pipelines to adopt new versions?*
Make upgrading cheaper than not upgrading. Channel consumers adopt automatically at promotion. Tag-pinned consumers get an automated pull request per release (a dependency-update bot with a custom pattern for the `@Library` line, or a small script against the Git server's API) that includes the changelog and runs the repository's own pipeline as the test; passing pull requests for patch and minor versions can merge automatically. Publish a dashboard of versions in use per team; old versions print a deprecation notice with a removal date; versions outside the support window stop receiving fixes and, after notice, are removed. Keep major versions rare, and ship a migration script with each. For the stragglers, the platform team opens the pull request and the owning team only has to approve it.

### What a weak answer misses

- "Use tags" alone creates a 600-repository adoption problem and a long tail of unpatched versions; the release channel and automated upgrades are the other half.
- The revert was blocked by self-hosting; the emergency lever must not depend on the thing that is broken.
- Unit tests of pipeline Groovy do not exercise CPS or the sandbox; only runs on a real controller do.
- A global shared library runs with controller privileges, so its change control is a security matter (O05).
- Moving logic out of Groovy is what makes both testing and any future CI migration feasible (O08).

Related: O01 (controller as code), O05 (trusted versus sandboxed code), O07 (deploy pipelines pinned and resumable), O08 (portability), O09 (the same ring idea applied to services), O15 (expand–contract for interfaces).

---

## O05 — Production credentials in a build log

### The 60-second answer

There are two incidents and one root cause: the continuous integration (CI) system holds long-lived production secrets and hands them to any code that runs in it. First I respond: rotate the database password now, treat it as compromised from the moment the log was written, review database access since then, purge the log and every copy of it, and for the fork pull request assume every secret that build could reach is burned and rotate those too. Then I redesign around trust levels. Untrusted changes build with the pipeline definition from the target branch, on isolated single-use agents, with no credentials and no route to internal networks. Trusted builds get only the credentials scoped to their folder and environment. Production deploy rights exist only for protected branches, on a separate controller or folder. Agents are ephemeral, one build each. Finally I remove the stored secrets themselves: builds obtain short-lived cloud credentials through OpenID Connect (OIDC) federation or workload identity, and the production database password is not something CI should ever hold. Log masking stays on, but I describe it accurately: it is a typo guard, not a security control.

### Mechanism from first principles

**How a secret reaches a build.** Jenkins stores credentials in `credentials.xml` (global) or in a folder's configuration, encrypted with a key kept under `secrets/` on the controller. A pipeline asks for one by identifier:

```
withCredentials([string(credentialsId: 'prod-db-password', variable: 'DB_PASS')]) { sh '...' }

controller: decrypts the value  ->  sends it to the agent as an environment variable for that block
agent:      every process started inside the block inherits DB_PASS
log path:   agent stdout -> controller -> console log filter replaces exact occurrences with ****
```

The masking is a string replacement on the console stream for the exact secret value (and a few standard encodings in recent plugin versions; do not rely on that). It does nothing about:

- a transformed value: `echo $DB_PASS | base64`, a URL-encoded form, the first eight characters, one character per line;
- any channel other than the console: a file archived as an artifact, a test report, a `curl` to another host, a DNS lookup, the process table of a shared agent, a core dump;
- secrets that did not come through a binding: `env` or `printenv` prints variables injected by the agent's environment, the pod specification or a wrapper script, which Jenkins knows nothing about. That is the likely path in this scenario: the password was in the environment by some route other than a credentials binding, so nothing was masked.

So the security boundary is not the log. It is: **which code runs with which secrets in its environment**. Any code that executes in a build that holds a secret can exfiltrate it. The fork pull request simply made that explicit.

**Why the fork build was fatal.** A `Jenkinsfile` is a program. If the CI system takes the pipeline definition from the pull request head, then whoever can open a pull request can run arbitrary pipeline code with whatever that job can reach: its credentials, its agent, its network position. Even when the `Jenkinsfile` is taken from the trusted target branch, the build still executes the pull request's build scripts and tests (`build.gradle`, `Makefile`, a unit test), so untrusted code still runs on the agent. Protecting the `Jenkinsfile` controls which credentials are bound; it does not make the build trusted.

**Why shared long-lived agents multiply the damage.** A build leaves things behind: files in the workspace and in `~/.m2`, `~/.docker/config.json`, a Docker layer cache, background processes, modified tools on the `PATH`. On a shared static agent, an untrusted build at 10:00 can plant a modified compiler wrapper that the release build at 10:05 executes with release credentials. With 2,000 users and agents shared among all teams, every team's secrets are exposed to every other team's build scripts.

```
            UNTRUSTED                         TRUSTED                        PRIVILEGED
   fork PRs, first-time authors      branches in the repository     protected branch -> production
   --------------------------------  -----------------------------  ------------------------------
   Jenkinsfile from target branch    Jenkinsfile from branch        Jenkinsfile from protected branch
   no credentials                    folder-scoped, non-prod creds  short-lived prod role via OIDC
   single-use pod, no internal net   single-use pod, team namespace separate controller/folder,
   read-only caches                  read-only caches               dedicated agents, approvals
```

### Diagnosis

Incident response first, in this order:

1. **Scope the log leak.** When was the build, how long was the log readable, who and what read it. Jenkins itself keeps little read-audit; use the reverse proxy's access logs for `/job/.../console` and `/consoleText`, and remember copies: log forwarders (the same line is now in the central log platform and its archive), build-failure emails, chat notifications that quote log tails.
2. **Check use of the credential.** Database audit or connection logs for that user since the leak time: source addresses outside the application subnets, unusual hours, schema enumeration, bulk reads.

```sql
-- PostgreSQL with connection logging enabled: sessions for the leaked role by client address
-- (source depends on your logging setup: log_connections output, pgaudit, or the cloud provider's audit log)
SELECT client_addr, count(*), min(backend_start), max(backend_start)
FROM   pg_stat_activity WHERE usename = 'orders_app' GROUP BY client_addr;   -- current sessions only
```

3. **Scope the fork build.** Which credentials were bound in that job, what else was on that agent (other workspaces, cached tokens, cloud instance role reachable through the metadata endpoint), what the egress logs show for the external host. Assume everything reachable is compromised.
4. **Find the other cases.** Search for the pattern, not just this instance:

```bash
# Pipelines that dump the environment or interpolate secrets in Groovy strings
grep -rnE "^\s*(sh|bat)\s+['\"]+\s*(env|printenv|set)\b|set -x" --include=Jenkinsfile .
grep -rnE 'sh\s+"[^"]*\$\{?[A-Z_]*(PASS|TOKEN|SECRET|KEY)' --include=Jenkinsfile .

# Secrets already sitting in stored logs (run a secret scanner over the log store)
gitleaks detect --no-git --source /var/jenkins_home/jobs --report-path leaks.json
```

Jenkins also prints a warning in the build log when a secret is passed to `sh` through Groovy string interpolation; search logs for "Groovy String interpolation".

5. **Inventory credentials** in the controller: identifier, scope (global or folder), type, last rotation, which jobs use them. Global-scope production credentials usable by any job are the finding to expect.

### Fix

**Immediate.** Rotate the database password (dual-credential rotation so the application does not go down: create the new one, deploy, revoke the old). Delete the build and purge the line from the log platform and archives. Rotate everything the fork build could reach. Disable builds from fork pull requests until trust settings are in place. Move production credentials out of global scope today.

**Durable.**

1. Bind secrets correctly, in the narrowest block, without Groovy interpolation:

```groovy
pipeline {
  agent { label 'build-pod' }
  stages {
    stage('Publish') {
      steps {
        withCredentials([usernamePassword(credentialsId: 'artifact-repo-publisher',
                                          usernameVariable: 'REPO_USER',
                                          passwordVariable: 'REPO_PASS')]) {
          // Single quotes: the shell expands the variable. With double quotes Groovy would
          // put the secret into the command line, the process table and the step's log.
          sh 'set +x; ./ci/publish.sh --user "$REPO_USER" --password-env REPO_PASS'
        }
      }
    }
  }
}
```

2. Untrusted changes. In the multibranch or organisation-folder configuration of the source-control branch-source plugin, set the fork pull-request trust policy to trust nobody or only users with write permission; for untrusted authors Jenkins then uses the `Jenkinsfile` from the target branch. In addition, route those builds to an isolated agent class and bind nothing:

```groovy
// Jenkinsfile on the target branch
def untrusted = env.CHANGE_FORK != null          // set for pull requests from forks
def agentLabel = untrusted ? 'sandbox-pod' : 'build-pod'
pipeline {
  agent { label agentLabel }
  stages {
    stage('Build and test') { steps { sh './ci/build.sh' } }     // no credentials needed
    stage('Publish snapshot') {
      when { expression { !untrusted } }
      steps { /* credential-using steps only for trusted changes */ }
    }
  }
}
```

The `sandbox-pod` template runs in its own namespace with a default-deny egress policy apart from the dependency proxy, no service-account token, and no cloud identity:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: sandbox-egress, namespace: ci-untrusted }
spec:
  podSelector: {}
  policyTypes: [Egress]
  egress:
    - to:
        - namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: ci-infra } }
          podSelector: { matchLabels: { app: dependency-proxy } }
      ports: [{ protocol: TCP, port: 8081 }]
    - to:                                             # the Jenkins controller, for the agent connection
        - namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: jenkins } }
      ports: [{ protocol: TCP, port: 8080 }]
```

(DNS egress must be allowed as your cluster requires; a build that can resolve arbitrary names can exfiltrate through DNS, so use the proxy for resolution where possible.)

3. Scope credentials by folder and environment. Credentials defined on a folder are visible only to jobs inside it:

```
/payments                credentials: payments-nonprod-deployer, artifact-repo-publisher
/payments/deploy-prod    credentials: (none stored; role assumed via OIDC)
                         jobs: only protected branches; Configure permission: release managers only
```

4. Replace stored secrets with short-lived identity. With the OpenID Connect Provider plugin, Jenkins issues a signed identity token per build; the cloud provider trusts the controller's issuer URL and exchanges the token for temporary credentials:

```groovy
withCredentials([file(credentialsId: 'oidc-aws', variable: 'AWS_WEB_IDENTITY_TOKEN_FILE')]) {
  withEnv(['AWS_ROLE_ARN=arn:aws:iam::123456789012:role/ci-orders-deploy-prod',
           'AWS_ROLE_SESSION_NAME=jenkins-orders']) {
    sh 'aws sts get-caller-identity && ./ci/deploy.sh prod'
  }
}
```

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Federated": "arn:aws:iam::123456789012:oidc-provider/ci-deploy.example.com/oidc" },
    "Action": "sts:AssumeRoleWithWebIdentity",
    "Condition": {
      "StringEquals": {
        "ci-deploy.example.com/oidc:aud": "sts.amazonaws.com",
        "ci-deploy.example.com/oidc:sub": "https://ci-deploy.example.com/job/payments/job/deploy-prod/job/orders/job/main/"
      }
    }
  }]
}
```

The role is usable only by that job on that branch, for the session duration (15–60 minutes). The alternative is to give agent pods a workload identity (on Amazon EKS, a service account annotated with `eks.amazonaws.com/role-arn`), with a different service account and namespace per trust level. For the database: CI should not hold a production database password at all. Migrations run as a job inside the production environment (O13); where access is unavoidable, use dynamic database credentials from a secret manager with a lifetime of minutes.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Masking plus education | Prevents accidental echo of bound secrets | No protection against transformation, other channels or malice | Baseline only |
| No fork builds at all | Removes the untrusted class | Blocks external and cross-team contribution | Closed, small organisations |
| Fork builds without secrets on sandbox agents | Safe contribution | A second agent class; some checks (publishing, integration with real services) do not run until a maintainer approves | Default |
| Maintainer approval before any fork build | Human check on what runs | Latency; reviewers approve without reading | Added on top for sensitive repositories |
| Folder-scoped stored credentials | Limits lateral reach | Still long-lived; rotation remains manual work | Interim state |
| OIDC federation per job | No stored secret; scoped by job and branch; expires | Depends on controller's issuer being available and uncompromised; every target must support federation | Cloud APIs, registries, secret managers |
| Workload identity on agent pods | Nothing in Jenkins at all | Identity is per service account, not per job: anyone who can choose the pod template gets the role | When pod templates are restricted per folder |
| Separate deploy controller | Small attack surface for production rights | Another instance to run | When production deploys go through Jenkins at all |

### How the fix itself can fail

- **Jenkinsfile from target branch gives false comfort.** The pull request's build scripts still run. Guardrail: untrusted builds have nothing worth stealing and nowhere to send it.
- **The OIDC subject is too broad.** A trust policy with a wildcard such as `job/payments/*` lets any job in the folder, including a pull-request job, assume the production role. Guardrail: exact subjects for production roles; policy linting; alerts on role assumption from unexpected subjects.
- **The controller becomes the key.** Whoever controls the controller can mint tokens for any job. Guardrail: minimal administrators, minimal plugins on the deploy controller, script console restricted and audited (O08).
- **Pod template choice bypasses scoping.** A `Jenkinsfile` picks a pod template or service account bound to a privileged role. Guardrail: restrict cloud and pod-template use to authorised folders in the Kubernetes plugin's cloud configuration; admission policy forbidding arbitrary service accounts in CI namespaces.
- **Short-lived credentials leak into long-lived places.** A token written into an image layer or an artifact. Guardrail: secret scanning on artifacts and images; lifetimes short enough that a leak is expired before use.
- **Rotation breaks production** because the application and CI shared the credential. Guardrail: separate identities per consumer; dual-credential rotation.

### Follow-ups

**1.** *How do credentials reach a build, and what does masking protect?*
The controller decrypts the stored value and passes it to the agent for the duration of a `withCredentials` block as an environment variable or a temporary file; processes started in the block inherit it. Masking replaces exact occurrences of the value in the console log with asterisks. That protects against one thing: a well-meaning script printing the bound secret verbatim. It does not protect against encoded or partial values, secrets that entered the environment outside a binding, files, artifacts, network transmission, or other processes on a shared agent. It can even mislead, because very short secrets are either not masked or cause masking of innocent text. The honest summary for an interviewer: masking reduces accidents; isolation and scoping are the controls.

**2.** *How should builds of untrusted changes be handled?*
Classify by author trust, not by repository. For untrusted authors: pipeline definition from the target branch; no credential bindings; single-use agents in an isolated namespace or account with no cloud identity, no service-account token and egress limited to a dependency proxy; read-only caches so nothing they produce is consumed by trusted builds (O02); resource and time limits to prevent abuse as free compute. Checks that need secrets (publishing, deployment to a test environment, integration against real services) run only after a maintainer approves that specific commit, and approval is invalidated by new commits. Changes to the `Jenkinsfile` or CI scripts themselves get mandatory review by code owners.

**3.** *What do sandboxing and script approval cover?*
The Script Security plugin runs pipeline Groovy in a sandbox that checks each method call, constructor and field access against an allowlist; anything else stops the build and queues a signature for an administrator's approval. Scripts not run in the sandbox need whole-script approval. This protects the controller's Java process from pipeline authors: without it, any `Jenkinsfile` could call internal APIs, read every credential or reconfigure security. It does not cover: what `sh` does on the agent (arbitrary code, by design); global shared libraries, which are trusted and run outside the sandbox (O04); and approvals themselves, since approving a signature like access to the Jenkins singleton effectively grants administrator rights to every pipeline. So the practice is: never approve signatures to make a pipeline work; put the capability into a reviewed library step or a CLI tool instead, and audit the approved list.

**4.** *How do you scope what a pipeline can access?*
Along four axes. Credentials: defined on the folder that needs them, never global; production ones only in a deploy folder whose jobs build protected branches. Identity: a role per service and environment, assumable only by the specific job. Agents: per-build pods in per-team or per-trust-level namespaces, with network policies, so a build cannot reach another team's services or the cloud metadata endpoint. Jenkins permissions: folder-level role assignments so only owners can configure jobs or read sensitive logs; 2,000 readers of every log is itself a finding. The agent-to-controller boundary is enforced by Jenkins and cannot be disabled in current versions, and the controller has zero executors so no build runs with the controller's file access (O01).

**5.** *How do you move away from stored long-lived secrets?*
Inventory, then replace by class. Cloud provider access: OIDC federation from Jenkins or workload identity on agents, with roles scoped by job and branch. Container registry and artifact repository: tokens obtained through the same federation, or short-lived tokens issued by the repository. Source control: an app installation with expiring tokens instead of personal access tokens. Databases and third-party APIs: dynamic secrets from a secret manager, or better, remove the need (deploys become pull-based so CI needs only permission to write a desired-state repository, O07). What cannot be federated stays in an external secret manager with automatic rotation, fetched at run time, scoped by folder. Measure progress as the count of static credentials on the controller and their maximum age, and alert on any new global-scope credential.

### What a weak answer misses

- Rotation without investigation: the question is not only "is the password changed" but "was it used, and what else could that build reach".
- Treating masking as a control, or treating "Jenkinsfile from the target branch" as making a fork build safe.
- Shared long-lived agents as a cross-team, cross-trust-level persistence mechanism.
- Federation scoped too broadly simply moves the problem from a stored secret to a permissive trust policy.
- The CI system as a whole is production: its administrators, plugins and shared libraries all sit inside the production trust boundary.

Related: O01 (zero executors on the controller, externalised state), O04 (trusted global libraries), O06 (ephemeral isolated agents), O07 (pull-based deploys reduce CI's privileges), O08 (plugin surface), O13 (migration credentials), O19 and O20 (other supply-chain controls).

---

## O06 — Two hundred builds waiting for an agent

### The 60-second answer

Forty static agents are sized for neither the Monday peak nor the idle night, so the answer is elastic, per-build agents, but the first attempt traded queue time for three new problems that each have a known fix. Cold caches: move caching off the agent into remote services (a dependency proxy, a remote build cache, registry-backed layer caches) and bake tools into the agent image. Privileged image builds: use a builder that needs no Docker daemon and no privileged pod (Jib for Java, rootless BuildKit or Buildah otherwise; Kaniko's original repository was archived by Google in June 2025). Spot interruptions: classify builds, run short retriable build-and-test work on interruptible nodes with automatic retry, and run deploys, releases and long jobs on on-demand nodes. Then size pods from measured usage, and run the platform against two numbers: a queue-time objective (p95 time-to-agent under 60 seconds) and cost per build.

### Mechanism from first principles

**Why the queue forms.** The static pool is a fixed-rate server. If the average build occupies an executor for 12 minutes, 40 executors complete 40 × 60 / 12 = 200 builds an hour, 3.3 a minute. On Monday morning arrivals exceed that; a backlog of 200 takes 200 / 3.3 = 60 minutes to drain even if nothing else arrives, which matches waits above 40 minutes. At night the same 40 machines do nothing: 40 × 168 = 6,720 agent-hours a week paid for, of which perhaps a quarter is used. A fixed pool is simultaneously too small and too large.

**How an ephemeral agent comes to exist.** With the Jenkins Kubernetes plugin, an agent is a pod created for one build and deleted after it:

```
build enters queue with a label / pod template
  -> plugin creates Pod (agent container + build containers)             ~1 s
  -> scheduler places it; if no node has room, the node autoscaler adds one   0 s  | 60-180 s
  -> kubelet pulls images not already on the node                             0-5 s | 30-120 s
  -> containers start; agent process connects back to the controller          5-15 s
  -> checkout, dependency resolution (cold disk)                              10 s  | minutes
                                                         warm path about 20-30 s; cold path 3-5 min
```

Every item in the right-hand column is a cache miss of some kind: no node, no image layers, no dependencies. Elastic capacity moves the problem from "not enough executors" to "everything starts cold", and the design work is making the cold path rare and short.

**Why image builds wanted privilege.** `docker build` talks to a Docker daemon. Inside a pod that means either mounting the node's Docker or containerd socket (the build can then control every container on the node, which is root on the node) or running Docker-in-Docker as a privileged container (the container has nearly all kernel capabilities). Both break the isolation that per-build pods were supposed to give (O05). Building an image does not inherently need privilege: an image is a set of tar archives plus JSON metadata. What needs privilege is executing `RUN` steps in an isolated root filesystem using kernel features (mount, overlay filesystems, namespaces). Daemonless builders avoid it in different ways: Jib does not execute anything (it assembles layers from build outputs); Kaniko executed commands in its own container's filesystem and snapshotted it; rootless BuildKit and Buildah use user namespaces.

**Why spot nodes kill builds.** Interruptible instances are reclaimed with short notice (two minutes on Amazon EC2; around 30 seconds on some other providers). The pod is deleted, the agent disconnects, and the `sh` step's process is gone. A build is not a replicated service: there is no second copy to take over, so the only recoveries are retry or checkpoint. The expected waste is proportional to build length: with an interruption rate of 5% per node-hour, a 6-minute build is hit about 0.5% of the time, a 60-minute build about 5% of the time, and the long one loses far more work per hit.

**Why builds got slower even with enough agents.** Besides cold caches, CPU limits. A Java build tool sizes its worker pool from the processors it sees; with a container CPU limit of 2 on a 16-core node it either sees 2 (slow) or, with older runtimes, sees 16 and is throttled by the kernel's quota in every 100 ms period (slower and erratic, and a source of test timeouts, O03).

### Diagnosis

Separate the wait into its parts before fixing any of them.

```bash
# 1. Queue time versus run time, and why items are waiting
curl -s -u "$USER:$TOKEN" "https://ci.example.com/queue/api/json?tree=items[why,inQueueSince,task[name]]" \
  | jq -r '.items[] | [.inQueueSince, .why] | @tsv' | cut -f2 | sort | uniq -c | sort -rn | head
#  142 There are no nodes with the label 'build-pod'          <- waiting for provisioning
#   31 Waiting for next available executor on ...             <- static pool saturated

# 2. Where does pod start-up time go? Events for a recent agent pod
kubectl -n ci get events --field-selector involvedObject.name=orders-pr-812-7-x9k2p \
  --sort-by=.lastTimestamp
#  0s   Scheduled / or FailedScheduling "0/12 nodes are available: 12 Insufficient cpu"  <- node scale-up
#  95s  TriggeredScaleUp
#  140s Pulling image "registry.example.com/ci/build-java:21-2026.11"
#  205s Pulled ... in 1m5s (image size 2.3GB)                                           <- cold pull
#  207s Started container

# 3. Were builds killed by node loss?
kubectl get events -A --field-selector reason=Killing | tail
kubectl get nodes -l karpenter.sh/capacity-type=spot      # label used by Karpenter; other autoscalers differ
#   Console log of the victim: "Agent was removed" / "Cannot contact <pod>: hudson.remoting.ChannelClosedException"

# 4. Actual resource use of build containers over two weeks (Prometheus)
#   quantile_over_time(0.95, container_memory_working_set_bytes{namespace="ci",container="gradle"}[14d])
#   rate(container_cpu_usage_seconds_total{namespace="ci",container="gradle"}[5m])
#   rate(container_cpu_cfs_throttled_periods_total{namespace="ci"}[5m])
#     / rate(container_cpu_cfs_periods_total{namespace="ci"}[5m])      > 0.25 means the limit is hurting
```

And inside the build: the lines that show a cold cache (`Downloading https://...` for every dependency, zero `FROM-CACHE` tasks, base image layers pulled in full). If p95 time-to-agent is dominated by node scale-up, the fix is headroom; if by image pull, image size and pre-pulling; if the build itself is slower, caches and CPU limits.

### Fix

**Immediate.** Keep a small on-demand floor of warm nodes during working hours and pre-scale before Monday 08:00; pre-pull the agent images onto every node; move deploy and release jobs to on-demand nodes today; add automatic retry for agent loss on build-and-test stages.

**Durable.** Two pod classes, selected by the pipeline.

```groovy
pipeline {
  agent none
  options { timeout(time: 20, unit: 'MINUTES') }
  stages {
    stage('Build and test') {                   // short, idempotent, retriable: interruptible capacity
      agent {
        kubernetes {
          yamlFile 'ci/pods/build-spot.yaml'
          defaultContainer 'gradle'
          retries 2                              // re-run the stage if the agent pod is lost
        }
      }
      steps { sh './gradlew --build-cache build' }
    }
    stage('Image') {
      agent { kubernetes { yamlFile 'ci/pods/build-spot.yaml'; defaultContainer 'gradle'; retries 2 } }
      steps { sh './gradlew jib --image=registry.example.com/orders:$GIT_COMMIT' }   // no daemon, no privilege
    }
    stage('Deploy staging') {                    // must not be interrupted: on-demand capacity
      agent { kubernetes { yamlFile 'ci/pods/deploy-ondemand.yaml' } }
      steps { sh './ci/deploy.sh staging' }
    }
  }
}
```

```yaml
# ci/pods/build-spot.yaml
apiVersion: v1
kind: Pod
metadata:
  annotations:
    karpenter.sh/do-not-disrupt: "true"        # blocks voluntary consolidation, not spot reclaim
spec:
  nodeSelector:
    karpenter.sh/capacity-type: spot           # deploy-ondemand.yaml uses "on-demand"
  tolerations:
    - { key: ci-spot, operator: Exists, effect: NoSchedule }
  automountServiceAccountToken: false
  securityContext: { runAsNonRoot: true, runAsUser: 1000, fsGroup: 1000 }
  containers:
    - name: gradle
      image: registry.example.com/ci/build-java:21-2026.11   # JDK, Gradle distribution, tools baked in
      command: ["sleep"]
      args: ["infinity"]
      env:
        - { name: GRADLE_RO_DEP_CACHE, value: /cache/gradle-ro }   # read-only dependency cache
      resources:
        requests: { cpu: "4", memory: 8Gi, ephemeral-storage: 20Gi }
        limits:   { memory: 8Gi }              # memory limit = request; no CPU limit
      volumeMounts:
        - { name: gradle-ro, mountPath: /cache/gradle-ro, readOnly: true }
  volumes:
    - name: gradle-ro
      persistentVolumeClaim: { claimName: gradle-deps-snapshot, readOnly: true }
```

Caching, in order of preference: a repository-manager proxy and remote build cache in the same cluster (shared safely because they are content-addressed services, O02); tool distributions baked into the image; a read-only dependency snapshot refreshed nightly by a trusted job and mounted by every pod (Gradle supports this through `GRADLE_RO_DEP_CACHE`); registry-backed layer caches for image builds. Not a shared read-write volume.

For images that need a Dockerfile, rootless BuildKit in the pod (from the BuildKit project's Kubernetes examples; the unconfined profiles are the price of rootless mode on clusters without user-namespace support, so verify what your cluster version offers):

```yaml
    - name: buildkit
      image: moby/buildkit:rootless            # pin a version tag in practice
      command: ["sleep"]
      args: ["infinity"]
      securityContext:
        runAsUser: 1000
        runAsGroup: 1000
        seccompProfile: { type: Unconfined }
        appArmorProfile: { type: Unconfined }
```

```bash
BUILDKITD_FLAGS=--oci-worker-no-process-sandbox buildctl-daemonless.sh build \
  --frontend dockerfile.v0 --local context=. --local dockerfile=. \
  --import-cache type=registry,ref=registry.example.com/orders:buildcache \
  --export-cache type=registry,ref=registry.example.com/orders:buildcache,mode=max \
  --output type=image,name=registry.example.com/orders:"$GIT_COMMIT",push=true
```

Headroom so the first builds of a burst do not wait for nodes: low-priority placeholder pods that reserve a few nodes' worth of capacity and are evicted the moment real agents need the room, scheduled up before the morning peak and down at night.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Static agents | Warm caches, no start-up delay | Fixed capacity, idle cost, state leaks between builds (O05) | Hardware-bound builds (macOS, devices), licence-bound tools |
| Ephemeral pods on on-demand nodes | Elastic, isolated, uninterrupted | Full price; cold start | Deploys, releases, long builds |
| Ephemeral pods on spot nodes | 60–90% cheaper compute (varies by provider and time) | Interruptions; needs retry and idempotent stages | Short build-and-test stages |
| Warm headroom (placeholder pods) | Removes node scale-up wait for bursts | Pays for idle headroom | Predictable peaks |
| Jib | No daemon, fast incremental layers | Java only; no arbitrary `RUN` steps | JVM services |
| Rootless BuildKit / Buildah | Full Dockerfile support without a privileged pod | Relaxed seccomp/AppArmor or user namespaces; slower storage drivers | General image builds |
| Kaniko | Unprivileged, simple | Upstream archived June 2025; a maintained fork exists (Chainguard) with no major feature work planned | Existing users, while migrating |
| Separate build service (BuildKit daemons on dedicated nodes) | Strong cache locality, privilege confined to one isolated pool | A shared service to secure and scale | Large image-build volume |

### How the fix itself can fail

- **Retry re-runs something that is not idempotent.** A stage that published an artifact or deployed is retried after an interruption. Guardrail: retries only on stages classified retriable; publishing steps are idempotent by version (O07).
- **Retry storms.** A spot shortage kills many builds, all retry at once onto the same shrinking pool. Guardrail: bounded retries, fallback of the second attempt to on-demand, several instance types and zones.
- **Read-only cache goes stale or is poisoned.** Guardrail: refreshed only by a trusted job, mounted read-only, verified by checksums; builds still work without it.
- **Requests too low.** Pods pack densely, nodes run out of memory, and the kernel kills build processes (exit code 137). Guardrail: memory request equals limit; sized from p95 of measured usage; alert on out-of-memory kills.
- **Ephemeral storage exhaustion.** Workspaces and layer caches fill the node disk and the kubelet evicts pods. Guardrail: `ephemeral-storage` requests, nodes with adequate local disk.
- **Controller overload.** Hundreds of concurrent agent connections and pod launches load the controller. Guardrail: cap concurrent pods per cloud, monitor controller heap and queue, split controllers (O01).
- **Cost runaway.** A misconfigured job spawns unlimited pods. Guardrail: namespace resource quotas, per-folder concurrency limits, cost-per-build dashboards with alerts.

### Follow-ups

**1.** *How do ephemeral agents work, and what do they cost in start-up time?*
The Kubernetes plugin turns a queued build with a pod template into a pod: an agent container that connects back to the controller, plus the build's tool containers sharing a workspace volume; steps run in a named container; the pod is deleted when the build ends. Start-up cost is the sum of scheduling, possible node provisioning, image pull, container start and agent connection: 20–30 seconds when a node with the images exists, three to five minutes when a node must be created and multi-gigabyte images pulled. Reduce it with warm headroom, images pre-pulled or baked into the node image, smaller images (separate lean images per toolchain instead of one 5 GB image), and by reusing one pod for consecutive stages of the same build rather than a new pod per stage. I would publish p50 and p95 time-to-agent as the platform's main indicator.

**2.** *How do you keep caches warm without sharing state unsafely?*
Prefer caches that are network services with immutable, content-addressed entries: an artifact proxy, a remote build cache where only trusted branch builds write, a registry layer cache. They are safe to share because entries are keyed by content and concurrent writers cannot corrupt each other. For local speed, mount a read-only snapshot of the dependency cache produced by a trusted nightly job; many pods can mount it at once and no build can alter it. Avoid a read-write volume shared by concurrent builds: local dependency repositories are generally not designed for concurrent writers across machines, and a shared writable cache is a path for one build to tamper with another (O05). Node-local caches (a host directory per node) are a middle ground, acceptable only within one trust level.

**3.** *How do you build container images without privileged access?*
Pick the least powerful tool that does the job. For JVM services, Jib builds the image from the build outputs with no daemon and no command execution, and pushes only changed layers. For Dockerfile builds: BuildKit in rootless mode or Buildah, both of which run as a non-root user using user namespaces, at the cost of relaxed seccomp and AppArmor profiles on many clusters and somewhat slower layer storage. Kaniko was the common choice for years; Google archived the repository in June 2025, and although a fork receives security maintenance I would not start new work on it. If rootless constraints are unacceptable, run BuildKit as a separate service on a dedicated, tainted node pool and have builds submit to it, so privilege is confined to nodes that run nothing else. What I would not do is mount the node's container-runtime socket into build pods.

**4.** *Which builds can run on interruptible capacity?*
Those that are short, idempotent, automatically retriable, and whose interruption costs only time: compile, unit and component tests, static analysis, image builds pushed by digest. Not those that mutate shared state or are expensive to repeat: deployments, database migrations, releases that publish versions, long end-to-end suites (unless they checkpoint or are sharded so that only one shard is lost), and anything waiting on a human. A simple rule is by duration and side effects: under about 15 minutes and no external side effect means spot; everything else on-demand. Use `retries` on the stage's agent so loss of the pod re-runs the stage, cap the retries, and send the final attempt to on-demand capacity.

**5.** *How do you set resource requests for builds?*
From measurement. Collect two weeks of per-container usage per pipeline type. Memory: request and limit equal, at the p95–p99 of peak working set plus headroom, because memory is not compressible and an under-requested pod is killed. Also size the JVM heap explicitly inside that (build daemon heap plus forked test JVMs must fit). CPU: request near the average use during the busy phases so the scheduler packs honestly; no CPU limit, or a generous one, so compilation can burst and is not throttled; set the build tool's worker count to match the request. Ephemeral storage: request what the workspace and caches need. Offer a few T-shirt sizes (for example 2 CPU/4 GiB, 4/8, 8/16) rather than free-form values, review the distribution quarterly, and check packing: on a 16-core, 64 GiB node, a 4 CPU/8 GiB pod is CPU-bound at three pods per node after system reservations, so a 200-build peak needs about 67 such nodes; that number, times the node price, divided by builds, is the cost per build to track.

### What a weak answer misses

- Elasticity relocates the bottleneck to cold starts; without a caching design, builds get slower as queues get shorter.
- A persistent cache volume shared read-write is both a corruption risk and a cross-build attack path.
- Mounting the container-runtime socket or running privileged pods undoes the isolation that ephemeral agents exist to provide.
- Spot suitability is a property of the stage (duration, side effects, retriability), not of the repository.
- No objective for queue time and no cost per build means the platform cannot tell whether it is over- or under-provisioned.

Related: O01 (controller capacity and splitting), O02 (remote caches and test sharding), O03 (throttled agents cause flaky tests), O05 (agent isolation and identity), O07 (deploy stages must not be interrupted), C25 and the C-series for Kubernetes scheduling and resource settings.

---

## O07 — The controller restarted in the middle of a production deploy

### The 60-second answer

The pipeline was being used as the deployment's memory: "we are at step 4 of 7" existed only inside a Jenkins build, so when the controller restarted, production's real state and the pipeline's idea of it parted company, and the only recovery tool, "run it again from the top", replayed a step that was not safe to replay. I would fix this at three levels. Each step becomes idempotent and convergent: it declares the state it wants and checks what is already true, and one-off data changes are guarded by a ledger in the database they change. The orchestration moves out of continuous integration (CI): Jenkins builds an artifact and records the desired version in Git; a controller inside the cluster (Argo CD or Flux, with Argo Rollouts for progressive steps) reconciles towards it and holds the rollout state itself, so a Jenkins restart is irrelevant to an in-flight deploy. And the pipeline hygiene: approvals wait without holding an agent and expire, one deploy per environment is enforced by a lock plus milestones, deploy pipelines use maximum durability, and controller maintenance happens in a quiet state with no deploy running.

### Mechanism from first principles

**What Jenkins persists.** A Pipeline build is a Groovy program executed by an interpreter that can serialise its own state (continuation-passing style, CPS). After each step, depending on the durability setting, the controller writes the program state and the step graph to the build directory. On restart it reloads that state and continues from the last persisted step. The settings:

| Setting | Behaviour | Consequence |
|---|---|---|
| `MAX_SURVIVABILITY` | Persists on every step with atomic writes; slowest | Best chance of resuming exactly; recommended for deploy pipelines |
| `SURVIVABLE_NONATOMIC` | Persists every step, non-atomic writes | Faster on network file systems; small corruption window |
| `PERFORMANCE_OPTIMIZED` | Persists rarely | After an unclean shutdown the build may be unable to resume at all |

**What a step is doing when the controller dies.** The `sh` step is designed for this: it launches a wrapper on the agent that runs the script detached, writing output and the exit code to files in a control directory beside the workspace. The controller only polls those files. If the controller restarts and the agent is still there, it reattaches, reads the exit code and carries on. But many things are not like that:

```
survives a clean restart                    lost or ambiguous
------------------------------------------  -----------------------------------------------
sh/bat running on a still-connected agent   steps executing inside the controller JVM
position in the stage graph (durable modes) (HTTP calls, plugin steps without resume support)
input steps waiting for approval            code in @NonCPS methods, half-finished Groovy logic
locks held (persisted by the plugin)        anything since the last persist in PERFORMANCE_OPTIMIZED
                                            sh steps whose agent pod was deleted during the outage
                                            builds with resume disabled
```

In this incident the pipeline either could not resume (performance-optimised durability, or the deploy step ran in the controller JVM, or the ephemeral agent pod vanished while the controller was down), leaving production at "services 1–4 new, 5–7 old", a state no one designed for.

**Why re-running was dangerous.** A pipeline is an imperative script: "do A, then B, then C". Imperative steps are safe to replay only if each is idempotent: applying it twice equals applying it once. "Set image to version 42" is idempotent. "Add 100 loyalty points to every account affected by bug X" is not; the second run adds another 100. The pipeline had no record, outside itself, of which effects had already happened.

**The alternative model.** In a declarative, reconciled system the question "which step were we on?" does not exist:

```
 push model (today)                               pull model (GitOps)
 Jenkins build holds: plan, position, creds       Git holds: desired state (version 42)
        |  step 1..7, imperative                  cluster controller holds: observed state, rollout progress
        v                                                  |  loop: diff desired vs actual, converge
   production                                              v
 restart of Jenkins = lost position               production
                                                  restart of Jenkins = nothing; restart of the cluster
                                                  controller = it re-reads both states and continues
```

**The approval that held an agent.** A build that reaches `input` inside a stage with an allocated agent keeps that executor, its pod, its workspace and any lock for as long as the human takes: six hours here. With 40 executors that is 2.5% of capacity for one approval; ten such pipelines on a release day take a quarter of the pool to do nothing. On ephemeral agents it is a 4-CPU pod billed for six hours, and a spot reclaim during the wait kills the build.

### Diagnosis

After the incident, establish facts in this order.

```bash
# 1. What is actually running in production? Do not trust the pipeline's view.
kubectl -n prod get deploy -o custom-columns=NAME:.metadata.name,IMAGE:.spec.template.spec.containers[0].image,READY:.status.readyReplicas
kubectl -n prod rollout status deploy/orders --timeout=5s
helm -n prod history orders | tail -3      # a release stuck in "pending-upgrade" means an interrupted helm upgrade

# 2. Did the data fix run, and how many times?
#    Without a ledger you must infer from the data; with one:
psql -c "SELECT change_id, applied_at, applied_by, rows_affected FROM ops_change_log ORDER BY applied_at DESC LIMIT 5;"

# 3. Why did the build not resume? Controller log around the restart
grep -E "Resuming build|could not be resumed|was not resumable|FlowExecution|Failed to load" /var/log/jenkins/jenkins.log
#    and the build's own console: "Resuming build at ... after Jenkins restart"
#    followed by "Ready to run at ..." (resumed) or an error such as
#    "Agent ... was deleted; cancelling node body" / "Cannot resume: build was not durable"

# 4. What durability and resume settings did the job have?
grep -rnE "durabilityHint|disableResume" Jenkinsfile
#    plus the global default under Manage Jenkins > System (Pipeline Speed/Durability Settings)

# 5. Which builds are parked on input while holding an executor?
curl -s -u "$USER:$TOKEN" "https://ci.example.com/computer/api/json?tree=computer[displayName,executors[currentExecutable[url],idle]]" \
  | jq -r '.computer[] | select(any(.executors[]; .idle==false)) | .displayName'
#    cross-check with builds whose console ends in "Input requested"
```

For the design decision, also list every deploy step across pipelines and classify it: declarative and convergent, idempotent by key, or neither. The "neither" list is the risk register.

### Fix

**Immediate.** Reconcile production by hand to a single known version (finish the roll forward to all seven services, or roll all back, per O12). Audit the data fix and compensate for the double application. Until the redesign lands: deploy pipelines get maximum durability, plugin updates are applied only in a maintenance window after `quietDown` with no deploy running, and the data-fix step is removed from the deploy pipeline.

**Durable, part 1: steps that are safe to re-run.**

```sql
-- A one-off data correction that can be executed any number of times (PostgreSQL).
-- The ledger insert and the change are one statement in one transaction.
BEGIN;
WITH claimed AS (
  INSERT INTO ops_change_log (change_id, applied_by)
  VALUES ('2026-11-28-loyalty-backfill-OPS-4471', current_user)
  ON CONFLICT (change_id) DO NOTHING
  RETURNING change_id                      -- returns a row only on the first execution
)
UPDATE loyalty_account a
   SET points = points + 100
  FROM affected_accounts_ops_4471 f, claimed
 WHERE a.account_id = f.account_id;        -- no ledger row claimed -> zero rows updated
COMMIT;
```

On a second run the insert conflicts, `claimed` is empty and the update touches nothing; a concurrent second run blocks on the ledger's primary key until the first commits, then does nothing. The principle is that the guard and the effect commit together; a guard checked in one transaction and an effect applied in another can still double-apply. Better still, such fixes are versioned migrations run by the migration tool, which already keeps this ledger (O13).

Deploy steps declare a target and verify, never "do the next thing":

```bash
# Idempotent: same command, same result, whether it is the first run or the fifth
helm upgrade --install orders charts/orders -n prod \
  --set image.digest="$IMAGE_DIGEST" --atomic --timeout 10m
kubectl -n prod rollout status deploy/orders --timeout=10m
```

**Durable, part 2: CI builds, a reconciler deploys.**

```groovy
pipeline {
  agent none
  options {
    disableConcurrentBuilds()
    durabilityHint('MAX_SURVIVABILITY')
    timeout(time: 2, unit: 'HOURS')
  }
  stages {
    stage('Build and push') {
      agent { label 'build-pod' }
      steps { sh './ci/build-and-push.sh' }      // writes image-digest.txt, stashed below
      post { success { stash name: 'digest', includes: 'image-digest.txt' } }
    }
    stage('Approve production') {
      agent none                                  // no executor, no pod, no workspace while waiting
      options { timeout(time: 30, unit: 'MINUTES') }   // an unanswered request aborts
      input {
        message 'Promote this build to production?'
        ok 'Promote'
        submitter 'release-managers'
      }
      steps { milestone 10 }                      // an older build that approves later is aborted
    }
    stage('Record desired state') {
      agent { label 'deploy-pod-ondemand' }
      options { lock(resource: 'env-prod-orders') }    // Lockable Resources plugin
      steps {
        milestone 20
        unstash 'digest'
        sh '''
          set -eu
          git clone --depth 1 https://git.example.com/platform/env-prod.git env && cd env
          yq -i ".image.digest = \\"$(cat ../image-digest.txt)\\"" apps/orders/values.yaml
          git commit -am "orders: $(cat ../image-digest.txt) (build $BUILD_URL)" || echo "no change"
          git push origin HEAD:main
        '''
      }
    }
  }
}
```

Committing the same digest twice is a no-op, so this stage is idempotent, and the pipeline ends there. The cluster's GitOps controller applies the change and an Argo Rollouts `Rollout` walks the canary steps (O09), with the progress stored in the `Rollout` object's status in the cluster. A multi-service release is one commit changing several versions; ordering between services should not be needed if they are compatible (O15).

Better than an `input` step for regulated approvals: the approval is the review of the pull request against the environment repository, which gives an audit trail, two-person control and no waiting build at all.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Imperative pipeline with idempotent steps and max durability | Smallest change from today | Position still lives in Jenkins; resume is best-effort; every step must be audited | Short term; small estates |
| GitOps reconciliation (Argo CD / Flux) | Deploy survives any CI failure; Git is the audit log; drift is corrected | New components to run; feedback to the pipeline is asynchronous; secrets and ordering need their own patterns | Kubernetes workloads, default |
| Dedicated deploy orchestrator (Spinnaker, a cloud deploy service) | Purpose-built pipelines, rollbacks, approvals | Another platform to own | Multi-cloud or VM fleets |
| `input` step with `agent none` and timeout | Simple manual gate | Approval state is still inside a build; lost if the build is | Low-frequency manual promotions |
| Approval as a pull-request review | Durable, auditable, no held resources | Slower loop; needs branch protection configured correctly | Production promotion in regulated settings |
| Jenkins `lock` | Serialises deploys from one controller | Does not cover deploys from elsewhere; stale locks after crashes | Together with a lock in the deploy system |

### How the fix itself can fail

- **Resume replays a step.** After a restart Jenkins may re-execute the step that was in flight. Guardrail: this is exactly why every step must be idempotent; durability is not a substitute.
- **Reconciler and humans fight.** Someone hot-fixes with `kubectl` during an incident and the controller reverts it. Guardrail: a documented "pause sync" procedure, and the fix goes through Git as soon as possible.
- **The pipeline reports success when the commit lands, not when the rollout is healthy.** Guardrail: the rollout's own analysis decides (O09), and notifications come from the deploy system; if the pipeline must wait, it polls with a timeout and treats its own death as harmless.
- **Stale lock.** A build dies holding `env-prod-orders` and the next deploy queues forever. Guardrail: timeouts on the locked stage, an alert on lock age, a runbook to release.
- **Milestones abort a wanted build.** A hotfix build started earlier is cancelled when a later build passes the milestone. Guardrail: understand that milestones enforce "newest wins"; for a hotfix, the hotfix must be the newest commit.
- **The environment repository becomes the bottleneck or the attack path.** Write access to it is production access. Guardrail: branch protection, required reviews, signed commits, narrow write credentials for CI (O05).
- **Approval timeout too short** for a real change-approval process: builds abort and people re-run and rubber-stamp. Guardrail: move long approvals out of the build.

### Follow-ups

**1.** *What survives a controller restart, and what does not?*
With durable settings and a clean restart: the build's position in the stage graph, variables that are serialisable, waiting `input` steps, held locks, and `sh` steps on agents that stay connected (the script keeps running on the agent and the controller picks up its exit code afterwards). Not surviving: work executing inside the controller process at that moment; `@NonCPS` code mid-flight; builds marked non-resumable; everything since the last persist under `PERFORMANCE_OPTIMIZED` if the shutdown was not graceful; and steps whose agent is gone, which for ephemeral pods is common because the pod may be removed or may give up reconnecting. The honest engineering position: resume is an optimisation that usually works, so design as if it never does.

**2.** *What makes a deploy step safe to re-run?*
It must be idempotent and, ideally, convergent. Techniques: express the step as desired state (apply a manifest, set a version) rather than a delta; make the artefact identifier immutable (image digest, not a tag); precondition checks ("if already at version 42, do nothing"); idempotency keys or a ledger for one-off operations, written in the same transaction as the effect; compare-and-set on versions so two actors cannot interleave; and no step whose correctness depends on a previous step's in-memory output. Operations that cannot be made idempotent (sending customer emails, charging cards) do not belong in a deploy pipeline. Then test it: the pipeline's own test environment kills the build at random points and re-runs it.

**3.** *Where should approval gates sit, and what should they hold?*
After the artefact is built and verified, before the stage that changes production, and outside any agent. A waiting gate should hold nothing scarce: no executor, no pod, no environment lock (acquire the lock after approval, otherwise a slow approver blocks all other deploys). It should have a timeout, a restricted submitter group, and should record who approved which immutable artefact. On resumption after approval the pipeline must re-validate that the world has not moved: the `milestone` step aborts older builds once a newer one has passed, which prevents a stale approval from deploying an old version over a new one. For anything that takes hours (change boards), approval is better modelled as a pull-request review or a ticket state that triggers a new short pipeline than as a build parked for the duration.

**4.** *Should CI orchestrate deployments at all? What is the alternative model?*
CI is good at building, testing and producing immutable artefacts; it is a poor home for long-lived, stateful, production-critical orchestration because its runs are ephemeral, its controller is a single process, and it needs standing credentials to production. The alternative is continuous delivery by reconciliation: desired state in Git, a controller inside each environment that pulls and converges, progressive delivery handled by a rollout controller with automated analysis. CI's role shrinks to "build, test, publish, propose the new desired state". Benefits: no production credentials in CI, deploys that survive CI outages (O01), an audit trail in Git, rollback as a revert. Costs: more components, asynchronous feedback, and patterns to learn for secrets and cross-service ordering. For non-Kubernetes targets the same separation can be had with a deploy service that owns state. I would still let CI trigger and observe; I would not let it be the only holder of rollout state.

**5.** *How do you prevent two deploys running at once?*
In layers, because any single layer has gaps. In the pipeline: `disableConcurrentBuilds()` for the job, a `lock` on a named resource per environment and service (or per environment, if deploys must be serial across services), and `milestone` steps so a superseded build cannot proceed. In the deploy system: the reconciler serialises changes per application by construction, and a rollout controller will not start a second rollout while one is progressing without superseding it explicitly. For imperative tools, use their own state lock (Helm refuses a second operation on a release with one pending; Terraform locks state). And at the organisational level, deploy windows or sync windows for sensitive periods. The lock belongs as close to the thing being changed as possible; a Jenkins lock does nothing about the engineer deploying from a laptop.

### What a weak answer misses

- Durability settings and resume do not make a pipeline safe; idempotent steps do.
- The pipeline's position is not the system's state; after any interruption, inspect production, not the build.
- An approval that holds an agent also holds a lock and a workspace, and blocks others; moving it to `agent none` is the minimum, moving it out of the build is better.
- Pull-based deployment removes both the restart problem and standing production credentials from CI.
- Plugin updates on a live controller during a deploy window are a change-management failure; controller changes go through an image and a maintenance procedure (O08).

Related: O01 (controller disposability), O05 (CI credentials), O08 (controller upgrades), O09 (rollout analysis), O12 (rollback), O13 (migrations and data fixes outside the deploy path), O15 (no ordered deploys), C25 (Kubernetes rollout settings).

---

## O08 — One hundred and eighty plugins and a critical advisory

### The 60-second answer

These are two decisions on two timescales, and I would not let the second delay the first. The advisory is fixed this week by upgrading, safely: rebuild a staging controller from code with the target core and plugin set, replay a representative sample of real pipelines on it, snapshot production, upgrade in a window, and keep a tested way back. The last upgrade broke things for two days because production was the first place the combination of versions ever ran. The strategic question gets an evidence-based answer over the following weeks: inventory what the 180 plugins are actually used for, remove the unused and replace the unmaintained ones with command-line tools in containers, and make pipelines thin wrappers around portable scripts. That work pays off whether we stay or leave. Then compare platforms on total cost: migration effort for every pipeline, run cost, security posture, and what we lose. "Just move" is a twelve-to-eighteen-month programme with its own risk, so it is a possible conclusion but never a response to an advisory.

### Mechanism from first principles

**Why Jenkins upgrades break.** A plugin is Java code loaded into the controller's process, compiled against a particular core API and against other plugins. The controller is one classpath-like graph:

```
core 2.x  <-- plugin A (requires core >= X, plugin B >= 1.4)
          <-- plugin B (requires plugin C >= 2.0)
          <-- plugin Z (last release six years ago, calls an API core has since removed)
```

Three kinds of breakage follow from this structure.

1. **Binary incompatibility.** Core or a library plugin removes or changes an API; an old plugin that calls it fails at load time or, worse, at run time when a pipeline reaches that step (`NoSuchMethodError`, `ClassNotFoundException`). Platform shifts are the big cases: raising the minimum Java version, or moving to newer servlet and framework APIs, each of which strands plugins that were never updated. Check the upgrade guide for every LTS (long-term support) line you cross.
2. **Dependency resolution.** Upgrading one plugin pulls newer versions of its dependencies, which other plugins may not tolerate. With 180 plugins, of which perhaps 60 were chosen and 120 arrived as dependencies, nobody holds the graph in their head.
3. **One-way data changes.** Plugins persist configuration and build records as XML in `JENKINS_HOME`. A new version may rewrite them in a new format on first start. Downgrading the plugin afterwards leaves data the old version cannot read. This is why "roll back the plugin" is not a real rollback without a snapshot of the data taken before.

**Why unmaintained plugins matter beyond compatibility.** Every plugin runs with the controller's full privileges and many expose HTTP endpoints. The Jenkins security team publishes advisories for plugins as well as core; for an abandoned plugin an advisory may be published with no fix, and the only remediation is removal. Thirty unmaintained plugins are thirty pieces of privileged code with no one to patch them.

**Why "180" understates and overstates.** It overstates because many are library plugins (shared API wrappers) with no user-visible function. It understates because the real coupling is in `Jenkinsfile`s: each pipeline step name (`sh`, `junit`, `withCredentials`, `slackSend`, `sonarQubeEnv`) is provided by a plugin, so removing a plugin breaks every pipeline that calls its steps, and migrating to another CI system means re-expressing every one of those calls.

**The migration arithmetic.** If the estate is 2,300 jobs (as in O01), suppose they collapse into 600 distinct pipelines of perhaps eight archetypes. At an average of one engineer-day per pipeline to port, test and cut over, that is 600 engineer-days, about 2.7 engineer-years, before the platform work (runners, identity, caches, secrets, templates), training, and the period of running both systems. If pipelines are thin (three stages calling `./ci/build.sh`, `./ci/test.sh`, `./ci/publish.sh`), the per-pipeline cost falls to an hour or two and can be scripted. Portability is the variable that decides whether migration is affordable, and it is under our control today.

### Diagnosis

Evidence for the upgrade:

```bash
# 1. What does the advisory affect, and which versions fix it? (jenkins.io/security/advisories)
#    Note the fixed LTS version and whether any installed plugin is also named.

# 2. What would change? The plugin manager CLI reports updates and known security warnings
jenkins-plugin-cli --war /usr/share/jenkins/jenkins.war --plugin-file plugins.txt --available-updates
jenkins-plugin-cli --war /usr/share/jenkins/jenkins.war --plugin-file plugins.txt --view-security-warnings

# 3. Which LTS lines are crossed? Read each line's upgrade guide (jenkins.io/doc/upgrade-guide/)
#    for Java version requirements and plugins that must be upgraded before or with core.
```

Evidence for the plugin surface. In the script console (administrators only; verify method names against your core version's Javadoc):

```groovy
// Plugins nobody depends on, with update and deprecation status: candidates for review
Jenkins.instance.pluginManager.plugins
  .findAll { it.dependents.isEmpty() }
  .sort { it.shortName }
  .each { p -> println "${p.shortName}:${p.version} active=${p.isActive()} hasUpdate=${p.hasUpdate()}" }
```

```bash
# Which pipeline steps are actually used across all repositories? (maps to plugins via the
# Pipeline Steps Reference on jenkins.io or /pipeline-syntax/ on the controller)
grep -rhoE "^\s*[a-zA-Z][a-zA-Z0-9]+\s*[\(\{ ']" --include=Jenkinsfile . \
  | tr -d " ({'" | sort | uniq -c | sort -rn | head -60
#   2210 sh
#    590 junit
#    410 withCredentials
#     37 slackSend
#      3 someObscureStep       <- three pipelines stand between you and removing a plugin
```

Complement with the Plugin Usage plugin's report (which jobs use which plugin; it is less complete for Pipeline steps than for classic job types), the administrative monitors already on the controller (deprecated plugins, security warnings, "old data"), and each plugin's page on plugins.jenkins.io: last release date, health score, open security issues, adoption status.

Evidence for the strategic question: number of pipelines by archetype; proportion that are thin versus heavy Groovy; platform team hours per month spent on Jenkins operations; incident count attributable to CI; agent and controller cost; a list of features in use that a candidate system lacks.

### Fix

**The upgrade (days).**

1. Build the candidate image from code: target LTS core, plugin versions resolved and pinned.

```text
# plugins.txt  (every plugin pinned, including transitive ones; versions shown are placeholders)
configuration-as-code:<version>
workflow-aggregator:<version>
kubernetes:<version>
git:<version>
credentials-binding:<version>
job-dsl:<version>
```

2. A pipeline that proves the candidate before anyone touches production:

```groovy
pipeline {
  agent { label 'platform-pod' }
  options { timeout(time: 60, unit: 'MINUTES') }
  stages {
    stage('Build controller image') {
      steps { sh './ci/build-controller-image.sh "$CANDIDATE_TAG"' }
    }
    stage('Boot and check') {
      steps {
        sh '''
          set -eu
          ./ci/start-staging-controller.sh "$CANDIDATE_TAG"       # same JCasC as production, test secrets
          ./ci/wait-for.sh https://ci-staging.example.com/login 300
          # No plugin failed to load, no JCasC error
          ! ./ci/staging-logs.sh | grep -E "SEVERE|Failed to load|ConfiguratorException"
          ./ci/assert-no-failed-plugins.sh https://ci-staging.example.com
        '''
      }
    }
    stage('Replay representative pipelines') {
      steps { sh './ci/replay.sh --controller https://ci-staging.example.com --set ci/replay-set.txt' }
    }
  }
}
```

The replay set is chosen for coverage, not at random: for every distinct pipeline step in use, at least one pipeline that exercises it; every archetype; every agent type; the shared library's samples (O04); a deploy pipeline pointed at a test environment. If a restore of production `JENKINS_HOME` (from a snapshot, with secrets replaced) is mounted in staging, the test also covers the data-format upgrade.

3. Production cut-over: announce a window; put the controller in quiet mode and let builds drain; snapshot the `JENKINS_HOME` volume; deploy the new image; run smoke pipelines; release the queue. Rollback is the previous image plus the snapshot, and it has been rehearsed in staging. Keep the deploy controller separate so production deploys are never blocked by this (O01, O07).

4. If an abandoned plugin blocks the upgrade: remove it and patch the three pipelines that used it, rather than holding the whole controller on a vulnerable core.

**Reducing the surface (weeks).** For each plugin: used or unused; maintained or not; replaceable by a CLI in a container or not. Typical outcomes: remove unused ones; replace "tool wrapper" plugins (scanners, cloud CLIs, notifications, build tools) with the vendor's CLI in a pinned image called from `sh`; keep the core set that is genuinely Jenkins (Pipeline, source-control integration, credentials, Kubernetes agents, JCasC, JUnit). A realistic target is 180 to about 60.

**The thin pipeline (the portability fix).**

```groovy
pipeline {
  agent { kubernetes { yamlFile 'ci/pod.yaml'; defaultContainer 'tools' } }
  options { timeout(time: 15, unit: 'MINUTES') }
  stages {
    stage('Build')   { steps { sh './ci/build.sh' } }
    stage('Test')    { steps { sh './ci/test.sh' } }
    stage('Publish') { when { branch 'main' }; steps { sh './ci/publish.sh' } }
  }
  post { always { junit allowEmptyResults: true, testResults: 'build/test-results/**/*.xml' } }
}
```

**The answer to the VP.** "We are patching this week. In six weeks I will bring a comparison with numbers: what it costs to stay and fix our Jenkins properly, what it costs to move, and what each buys. Meanwhile we are doing the work that both options need."

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Upgrade in place, no staging | Fast | Production is the test; one-way data changes; this is what failed last time | Never for a 180-plugin controller |
| Staging rebuilt from code + replay | Finds incompatibilities before users do; repeatable every month | Needs the controller-as-code investment (O01) and a maintained replay set | Default |
| Blue/green controllers (new controller beside the old, move folders across) | Real rollback; gradual | Build history split; double agents and webhooks during the move | Major version jumps |
| Stay on Jenkins, reduced plugin set, thin pipelines | Lowest migration cost; keeps flexibility and self-hosting | Still operate a stateful controller; talent and perception issues | Estates with heavy investment and working platform team |
| Move to a hosted or integrated CI system | No controller to run; native integration with source control; managed runners | Port every pipeline; new constraints and costs; vendor dependence; self-hosted runners may still be needed for network access | When run cost and risk of Jenkins exceed migration cost, shown with numbers |
| Managed Jenkins from a vendor | Supported upgrades and HA | Licence; still Jenkins pipelines | When the problem is operations, not the tool |

### How the fix itself can fail

- **The replay set is unrepresentative.** The one pipeline that uses an obscure step is not in it and breaks in production. Guardrail: derive the set from the step-usage inventory; fail the staging gate if any used step has no covering pipeline.
- **Staging differs from production** (different agents, missing credentials, no real load). Guardrail: same image, same JCasC, same agent templates; after cut-over, watch failure rate by pipeline against the previous week and be ready to roll back within the first hour.
- **Rollback after data upgrade.** Builds that ran on the new version have records the old cannot read. Guardrail: decide quickly; the snapshot rollback loses the builds since cut-over, which is acceptable for an hour, not for a week.
- **Removing a "unused" plugin** that a rarely-run job needs (quarterly release, disaster-recovery drill). Guardrail: disable before uninstalling, keep for a cycle, and search job configurations and `Jenkinsfile`s, not just recent builds.
- **Replacing plugins with shell** loses things plugins did well (credential masking, result visualisation, resume). Guardrail: keep plugins for integration points that need the controller; move only tool invocations.
- **Migration stalls at 80%.** The easy pipelines move, the hard 20% remain, and two systems are run indefinitely. Guardrail: a decommission date agreed up front, hardest archetypes prototyped first, executive sponsorship for the tail.

### Follow-ups

**1.** *How do you upgrade safely?*
Make the upgrade a release of a versioned artefact, tested before production. Read the changelog and upgrade guide for every LTS line crossed (Java requirements, plugins that must move first). Resolve and pin the full plugin set against the target core with the plugin manager CLI. Build the image, boot it with the production configuration as code, and require a clean start: no failed plugins, no configuration errors. Replay representative pipelines. Snapshot production data, upgrade in a window with the queue drained, smoke test, then watch. Keep the old image and the snapshot for rollback. Do this monthly, in small steps along the LTS line, so that no single upgrade crosses years of changes; the two-day breakage was the price of upgrading rarely.

**2.** *How do you reduce the plugin surface?*
Inventory, classify, remove, and then prevent regrowth. Inventory which plugins provide which steps and job types, and which pipelines use them. Classify each as core integration (keep), tool wrapper (replace with the tool's CLI in a pinned container image), unused (remove), or unmaintained-but-used (replace or, if essential, fork and own it, which should be rare). Use plugin health scores, last release dates and open advisories from plugins.jenkins.io to rank risk. Remove in batches through the same staging and replay process. Then govern: plugins can be added only by a pull request to `plugins.txt` with a named owner and a justification; installing from the UI is disabled in practice because the image is rebuilt from the file.

**3.** *How do you evaluate a migration to another CI system?*
As a total-cost and risk comparison over three years, not a feature checklist. Costs to stay: platform engineers' time, infrastructure, incident cost, security exposure. Costs to move: porting every pipeline (count × hours, by archetype), rebuilding platform capabilities (runners in our network, identity federation, caches, secrets, templates, approvals), training, dual running, and migration risk to delivery. Benefits: operations removed, features gained, hiring and onboarding. Hard requirements act as filters: network access to internal systems, compliance and audit, cost model at our build volume, ability to run self-hosted runners, limits on concurrency and job duration. Then prototype: port one pipeline of each archetype, including the ugliest, and measure. The decision record states what would change the answer.

**4.** *What makes pipelines portable?*
The pipeline file contains orchestration only: which stages, in what order, on what runner, with which secrets. Everything else lives in the repository as scripts or build-tool tasks, executed inside pinned container images, runnable on a developer's machine with one command. Interfaces are standard formats rather than plugin features: JUnit XML for tests, OCI images, SARIF or JSON for scan results, an artifact repository for outputs. Credentials come from workload identity or OIDC federation, which every modern CI system supports, instead of a system-specific credential store (O05). No business logic in Groovy, no reliance on controller-side state, no steps that only exist as a plugin. A good test: can the build run with the CI system switched off? That is also the break-glass requirement from O01.

**5.** *How would you run such a migration?*
As a strangler, by archetype. Phase 0: make pipelines thin while still on Jenkins, which de-risks everything after. Phase 1: build the paved path on the new system for the commonest archetype, with templates, runners, identity and caches, and migrate a few volunteer teams; measure duration, reliability and developer feedback. Phase 2: freeze creation of new pipelines on Jenkins; migrate archetype by archetype with automated conversion where possible, each repository dual-running for a short period with outputs compared (same artefact digest or same test results). Phase 3: deploy and release pipelines last, with the most care, or moved to a reconciler instead (O07). Throughout: a dashboard of remaining pipelines per team, a published decommission date, and Jenkins kept patched until the end. I would not do a big-bang cut-over, and I would not let the old system linger without an owner.

### What a weak answer misses

- The advisory and the platform strategy are separate decisions; conflating them delays a security fix.
- Plugin downgrade is not a rollback when data formats have moved; the snapshot is.
- Plugin count is not the measure; the steps used in `Jenkinsfile`s are the real coupling.
- The investment that makes Jenkins safer (thin pipelines, fewer plugins, controller as code) is the same one that makes leaving cheap.
- A migration that stops at 80% leaves two CI systems and the worst pipelines on the old one.

Related: O01 (controller as code, staging rebuild), O04 (logic in tools, library samples as replay set), O05 (plugins inside the trust boundary, federation), O07 (deploys independent of the CI controller), O14 (making the case with evidence), O20 (responding to advisories at scale).

---

## O09 — The canary looked healthy; the full rollout did not

### The 60-second answer

The canary passed because it was asked a question it could answer "yes" to without evidence. It was judged against a fixed error threshold rather than against the old version under the same conditions; its sample was mostly health checks from one region, so it carried almost no information about real requests; ten minutes at 5% is too few requests to see anything but a catastrophe; and the actual regression was a capacity effect on a shared downstream database, which a small canary cannot produce by definition. The design I would put in place compares the canary with a baseline: fresh instances of the current version, the same size, started at the same time, receiving the same share of the same traffic. It judges them on user-facing indicators, saturation and per-request cost (database queries and CPU per request), with a statistical test over enough real requests. It steps through 5, 25, 50 and 100% with bake time at each, watches downstream systems at every step, and promotes or aborts automatically. Capacity regressions get their own defence: per-request cost extrapolated to full traffic, load tests, and a rollout paced so caches warm progressively.

### Mechanism from first principles

A canary is an experiment. Its verdict is only as good as its control group, its sample and its measured variables. All three were wrong.

**Control group.** A fixed threshold ("error rate below 1%") encodes no knowledge of what normal is right now. If the current version runs at 0.1% errors, a canary at 0.8% is eight times worse and passes. Comparing against the whole production fleet is better but still confounded: the fleet is long-running (warm caches, compiled hot paths, full connection pools), spread across all regions, and 19 times larger, so its percentiles are computed from a different population. A fresh canary can look worse than the fleet purely because it is fresh, or better because its region is quiet. The clean comparison removes every difference except the code:

```
                           load balancer / mesh
          90% ------------------+-------------+------------- 5% + 5%
           v                                  v                  v
   +----------------+                 +--------------+   +--------------+
   | stable fleet   |                 |  BASELINE    |   |   CANARY     |
   | version N      |                 |  version N   |   |  version N+1 |
   | long-running   |                 |  new pods    |   |  new pods    |
   | 38 pods        |                 |  2 pods      |   |  2 pods      |
   +----------------+                 +--------------+   +--------------+
                                      same age, same size, same traffic mix,
                                      same time window  ->  only the code differs
```

This is the approach of Netflix and Google's Kayenta: metrics from canary and baseline are compared with a non-parametric test (Mann–Whitney U), each metric is classified as pass or fail, and the proportion passing gives a score with thresholds for promote, hold or abort.

**Sample.** Statistical power is arithmetic. Suppose the service handles 1,000 real requests per second and the true error rate would rise from 0.10% to 0.20%. A common rule of thumb for 80% power at 5% significance is `n ≈ 16 · p(1−p) / δ²` per group: with p ≈ 0.0015 and δ = 0.001, n ≈ 16 × 0.0015 / 0.000001 = 24,000 requests each. Five per cent of 1,000 req/s for ten minutes is 30,000 requests, so a doubling is just detectable, provided they are real requests. If 80% of the canary's traffic was health checks, it saw 6,000 real requests and could not detect a doubling. A subtler regression, 0.10% to 0.13%, needs about 16 × 0.00115 / 0.00000009 ≈ 204,000 requests per group: over an hour at 5%. Health checks also dilute ratios: 100 errors in 6,000 real requests is 1.7%, but with 24,000 always-successful health checks in the denominator it reads 0.33%.

**Measured variables.** The regression was "a per-instance cache that only hurt when all instances were cold". Per instance, a cold cache means more database queries per request. In numbers: say the old version made 1.2 queries per request and the new one makes 4 while its local cache fills. At 5% of 1,000 req/s the canary adds 50 × (4 − 1.2) = 140 queries per second to a database doing 1,200: invisible. At 100%, with every pod cold at once, the database sees 4,000 queries per second against a capacity of perhaps 2,500: saturation, and p99 triples for everyone. The canary's own latency and error rate were fine because the database still had headroom. But the canary did carry the signal: **queries per request** was 3.3 times the baseline's. Per-request cost is scale-free; multiply it by full traffic and compare with downstream capacity, and the failure is predictable at 5%.

Note the limit of the baseline here: if the new version only changed the cache from shared to per-instance, a fresh baseline pod of the old version still uses the warm shared cache, so the ratio shows clearly. If both versions had cold local caches, the comparison would correctly show no difference and the risk would be the restart-everything-at-once pattern of the rollout itself, which is a pacing problem (follow-up 4).

### Diagnosis

Reconstructing why the canary passed:

```
# 1. What was the canary's traffic made of? (Datadog metric queries; metric names are the
#    service's own request counters, tagged with path and region)
sum:checkout.http.requests{env:prod,version:2.41.0} by {http.route}.as_count()
sum:checkout.http.requests{env:prod,version:2.41.0} by {region}.as_count()
#    Right hypothesis looks like: /healthz and /ready are 80% of the count; one region is 100%.

# 2. How many real requests did it see in the ten minutes, and how many errors?
sum:checkout.http.requests{env:prod,version:2.41.0,!http.route:/healthz,!http.route:/ready}.as_count()
#    A few thousand requests and zero or one error: no statistical power.

# 3. Per-request cost, canary versus the old version in the same window
sum:checkout.db.queries{env:prod} by {version}.as_count() / sum:checkout.http.requests{env:prod} by {version}.as_count()
#    Old: about 1.2.  New: about 4.0.  The signal was present and not looked at.

# 4. Downstream view at 5% and at 100%
avg:postgresql.percent_usage_connections{db:checkout-primary}
avg:system.cpu.user{host:checkout-db-primary}
#    Flat at 5%; saturated minutes after 100%.
```

Also check how traffic reached the canary: was it selected by weight at the load balancer (representative) or by being one more pod behind a service in a single cluster (one region, share determined by pod count)? Was there session affinity or a routing rule that kept large tenants off it? Did the gate have a minimum-request-count condition? An analysis that returns "no data" and is treated as success is a common root cause. Finally, list which downstream metrics were in the gate: usually none.

### Fix

**Immediate.** Roll back or, if the caches have warmed, stabilise; then add to the existing gate: exclusion of health-check traffic, a minimum real-request count, and the database's saturation metrics. Slow the rollout so the next release does not replace all instances within minutes.

**Durable.** Argo Rollouts with traffic routing, an experiment step that runs baseline and canary side by side, and analysis templates that compare them. (The comparison metrics below are application-emitted counters carrying a pod-template-hash tag; that requires mapping the pod label to a metric tag in the Datadog agent configuration. Datadog's trace-derived metrics carry only a limited set of tags, so check which tags are available before using them for per-pod-group comparison.)

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata: { name: checkout, namespace: prod }
spec:
  replicas: 40
  strategy:
    canary:
      canaryService: checkout-canary
      stableService: checkout-stable
      trafficRouting:
        nginx: { stableIngress: checkout }       # or a service mesh / gateway integration
      steps:
        - experiment:                            # 5% canary + 5% baseline, compared for 30 min
            duration: 30m
            templates:
              - { name: baseline, specRef: stable, weight: 5 }
              - { name: canary,   specRef: canary, weight: 5 }
            analyses:
              - name: canary-vs-baseline
                templateName: canary-vs-baseline
                args:
                  - { name: baseline-hash, value: "{{templates.baseline.podTemplateHash}}" }
                  - { name: canary-hash,   value: "{{templates.canary.podTemplateHash}}" }
        - setWeight: 25
        - pause: { duration: 15m }
        - analysis: { templates: [{ templateName: downstream-headroom }] }
        - setWeight: 50
        - pause: { duration: 15m }
        - analysis: { templates: [{ templateName: downstream-headroom }] }
        - setWeight: 100
```

```yaml
apiVersion: argoproj.io/v1alpha1
kind: AnalysisTemplate
metadata: { name: canary-vs-baseline, namespace: prod }
spec:
  args:
    - name: baseline-hash
    - name: canary-hash
  metrics:
    - name: enough-real-traffic                  # refuse to judge on too little evidence
      interval: 5m
      count: 6
      successCondition: default(result, 0) >= 5000
      failureLimit: 2
      provider:
        datadog:
          apiVersion: v2
          interval: 5m
          aggregator: sum
          query: |
            sum:checkout.http.requests{env:prod,pod_template_hash:{{args.canary-hash}},!http.route:/healthz,!http.route:/ready}.as_count()
    - name: error-rate-delta                     # canary minus baseline, not an absolute threshold
      interval: 5m
      count: 6
      successCondition: default(result, 0) <= 0.001
      failureLimit: 1
      provider:
        datadog:
          apiVersion: v2
          interval: 5m
          aggregator: sum
          queries:
            a: sum:checkout.http.errors{env:prod,pod_template_hash:{{args.canary-hash}}}.as_count()
            b: sum:checkout.http.requests{env:prod,pod_template_hash:{{args.canary-hash}},!http.route:/healthz}.as_count()
            c: sum:checkout.http.errors{env:prod,pod_template_hash:{{args.baseline-hash}}}.as_count()
            d: sum:checkout.http.requests{env:prod,pod_template_hash:{{args.baseline-hash}},!http.route:/healthz}.as_count()
          formula: "(a / b) - (c / d)"
    - name: db-queries-per-request-ratio         # per-request cost: the scale-free capacity signal
      interval: 5m
      count: 6
      successCondition: default(result, 1) <= 1.2
      failureLimit: 1
      provider:
        datadog:
          apiVersion: v2
          interval: 5m
          aggregator: sum
          queries:
            a: sum:checkout.db.queries{env:prod,pod_template_hash:{{args.canary-hash}}}.as_count()
            b: sum:checkout.http.requests{env:prod,pod_template_hash:{{args.canary-hash}}}.as_count()
            c: sum:checkout.db.queries{env:prod,pod_template_hash:{{args.baseline-hash}}}.as_count()
            d: sum:checkout.http.requests{env:prod,pod_template_hash:{{args.baseline-hash}}}.as_count()
          formula: "(a / b) / (c / d)"
```

A second template, `downstream-headroom`, checks absolute saturation of shared dependencies at each weight (database CPU and connection usage, queue lag, the downstream services' own error budgets), because those are fleet-level facts that no per-pod comparison shows. Latency should be compared as distributions (p50, p95, p99 of canary against baseline with a tolerance) and, where the tooling allows, with a rank test rather than a difference of two noisy percentiles; Argo Rollouts can delegate to a Kayenta-style judge or to a job that runs the test (check provider support for your version). Flagger offers the same pattern (stepped weights, metric checks, automatic rollback) if that is the installed tool. Rollout mechanics such as surge and readiness are covered in C25.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fixed thresholds on the canary | Simple; catches total breakage | Blind to relative regressions; thresholds rot | Only as a floor ("never promote above 5% errors") |
| Canary versus whole stable fleet | No extra pods | Confounded by age, size, region mix | Low-traffic services where a baseline would starve |
| Canary versus fresh equal-size baseline | Isolates the code change | Extra capacity (two small groups); more routing complexity | Default for important services |
| Statistical judge (Mann–Whitney, Kayenta-style) | Robust to noise and non-normal metrics; fewer false verdicts | Needs enough data points; harder to explain; another component | High-traffic services with many metrics |
| Longer bake, more steps | More requests, more time-dependent effects seen | Slower delivery; releases overlap | Scale steps to traffic: enough requests, not a fixed clock |
| Traffic mirroring / shadow | Tests with full production load and no user impact | Writes must be suppressed or isolated; doubles downstream load | Read-heavy services, capacity-sensitive changes |
| Load test before release | Finds capacity regressions directly | Environment fidelity; cost | Changes to caching, pooling, query patterns |

### How the fix itself can fail

- **No data treated as success.** The canary receives no traffic, queries return nothing, defaults make conditions pass. Guardrail: the explicit minimum-traffic metric above, and `default()` values chosen so that missing data fails or is inconclusive where it matters.
- **Noisy verdicts.** With low traffic, small groups produce random differences and block good releases; people learn to override. Guardrail: thresholds from historical A/A comparisons (baseline against baseline), longer steps for low-traffic services, an inconclusive state that pauses rather than aborts.
- **Baseline and canary both degrade** (the database is slow for an unrelated reason): the comparison passes while users suffer. Guardrail: absolute service-level guardrails alongside relative ones.
- **The analysis depends on the monitoring system.** If Datadog is unreachable, rollouts stall or, with bad defaults, proceed blind. Guardrail: errors from the provider count towards failure limits; a documented manual path.
- **Sticky users on the canary** for the whole bake get the bad experience. Guardrail: small first step, fast abort, flags for risky behaviour (O11).
- **Two versions writing shared data** during long bakes surface compatibility bugs. Guardrail: N−1 compatibility is a precondition (O10, O12).
- **Abort does not undo side effects.** Requests served by the canary already wrote data. Guardrail: the same compatibility rules; canary analysis is not a substitute for reversible changes.

### Follow-ups

**1.** *What should the canary be compared against?*
Against a baseline that differs only in code: instances of the currently deployed version, created at the same time as the canary, the same number and size, in the same zones, receiving the same weighted share of the same traffic over the same window. That controls for warm-up, time-of-day, traffic mix and instance count. Comparing against a fixed threshold ignores current conditions; comparing against last week ignores today's traffic; comparing against the whole fleet confounds code with age and scale. Absolute thresholds remain as a safety floor, and for services with too little traffic to feed two small groups, comparison with the stable fleet over a longer window is the pragmatic fallback.

**2.** *Which metrics, and how much traffic and time, give a meaningful verdict?*
Three groups. User-facing: error rate by class, latency distribution, and business success (orders completed per request), all on real traffic with health checks excluded and broken down by endpoint so a rare endpoint's failure is not averaged away. Saturation: CPU, memory and garbage-collection time per pod, thread and connection pool usage, queue depths. Per-request cost: database queries, downstream calls, CPU-milliseconds and bytes per request, which reveal capacity effects at small scale. Plus downstream health at each step. For how much: work backwards from the smallest regression you want to catch and the base rate, as in the arithmetic above, and express the gate as a minimum number of real requests and a minimum duration (to cover periodic jobs, cache expiry and at least several metric intervals), not just a clock time. Ten minutes at 5% suits a service doing thousands of requests per second; a service doing ten needs hours or a different strategy.

**3.** *Which problems can a canary not detect?*
Anything that depends on scale: downstream saturation, connection-limit exhaustion when every pod opens a pool, thundering herds, lock contention. Anything that depends on time longer than the bake: memory leaks, slow resource exhaustion, certificate or token expiry, daily or monthly jobs. Anything in traffic the canary did not receive: other regions, large tenants, rare endpoints, batch and asynchronous consumers that are not weighted by the load balancer. Data problems that surface later: subtly wrong writes, incompatible formats read by another service next week. Interactions between two versions running together, and anything that changes outside the deploy (configuration, flags, infrastructure). Knowing this list is what tells you which other controls to keep: load tests, feature flags, compatibility rules, soak environments, and fast rollback.

**4.** *How do you handle load-dependent and capacity regressions?*
First, measure cost per request in the canary and extrapolate: if queries per request rose from 1.2 to 4, full traffic means 3.3 times the database load, and that can be compared with known headroom before promoting. Second, step the weights and bake at each (5, 25, 50, 100) while watching downstream saturation, so the curve is observed on the way up and the abort happens at 25%, not at 100%. Third, pace instance replacement so not every instance is cold together: limit surge, warm caches before readiness, or pre-populate. Fourth, test capacity where the canary cannot: a load test or mirrored traffic for changes that touch caching, pooling or query shape, flagged in review as capacity-sensitive. And protect the shared dependency itself with limits (connection caps, rate limits, load shedding) so a bad release degrades one service rather than saturating the database for all.

**5.** *Who decides promotion?*
The automation, according to a policy that people wrote and reviewed in advance. Humans are poor at comparing dashboards under time pressure and tend to promote because the release is wanted. So: pass means promote automatically, fail means abort and roll back automatically, inconclusive means pause and notify the owning team. The team owns the policy (metrics, thresholds, steps) as code alongside the service; the platform team owns the mechanism and sensible defaults. A manual override exists for emergencies, requires a stated reason, is logged, and is reviewed afterwards; frequent overrides are evidence that the analysis is noisy and needs fixing, not that judgement is better. Manual gates remain appropriate only for changes automation cannot assess, such as irreversible data changes.

### What a weak answer misses

- "More metrics for longer" without a control group still compares apples with pears.
- Health-check and single-region traffic make a canary statistically empty; a minimum real-request count is part of the gate.
- Capacity regressions do not appear in the canary's own health; per-request cost and downstream metrics are where they show.
- "No data" passing as success is one of the most common real-world failures of automated analysis.
- Canary analysis limits blast radius; it does not make changes reversible, so compatibility rules are still required.

Related: O10 (blue/green and shared state), O11 (flags as the other exposure control), O12 (rollback), O28 (percentiles and distributions), O30 (no-data handling), O33 (accounting for deploys in detection), O35 (burn-rate thinking for guardrails), C25 (Kubernetes rollout settings).

---

## O10 — Blue/green, and no way back

### The 60-second answer

Blue/green guarantees one thing: the old binaries are still running on their own instances, so request traffic can be pointed back at them quickly. It says nothing about state, and state is where this release broke: both colours share one database, the same queues and caches and the same external systems, so anything green changes there is changed for blue too. Green's schema migration and its new enum value made the shared data unreadable by blue, and the sessions in blue's memory were never shared at all. To make the switch reversible, the application versions must be compatible on one schema and one data set in both directions for the length of the rollback window. That means expand–contract schema changes (add first, remove releases later), a "readers before writers" rule for new values with the new write path behind a flag, and no state in process memory. Then I would switch gradually with weights after warming green, keep blue for a defined window, and choose blue/green only where its doubled capacity buys something that a canary does not.

### Mechanism from first principles

```
                         load balancer (the only thing blue/green switches)
                          /                                   \
                 +----------------+                    +----------------+
                 |  BLUE (v41)    |                    |  GREEN (v42)   |
   not shared:   |  heap sessions |                    |  heap sessions |
                 |  local caches  |                    |  cold caches   |
                 |  warm JIT/pools|                    |  cold JIT/pools|
                 +-------+--------+                    +--------+-------+
                         |                                      |
        -----------------+--------------- shared ---------------+-----------------
        | database + schema | queues/topics + consumer groups | distributed cache |
        | object storage    | search indexes | scheduled jobs | third parties     |
        ---------------------------------------------------------------------------
```

**The schema.** There is one schema. A migration that green "applies" is applied to blue's database. If it is not backward compatible (a renamed or dropped column, a new `NOT NULL` column without a default, a changed type, a tightened constraint), blue's SQL starts failing the moment the migration runs, which may be before the switch, and certainly after a switch back.

**The data.** Even with a compatible schema, the rows are shared. In the 20 minutes before the bug was found, at, say, 50 orders per second, green wrote 60,000 orders. Some carry a status value blue has never heard of. When blue reads such a row, a strict mapping (Java's `Enum.valueOf`, a persistence layer mapping an enum column by name) throws on the unknown value. One poisoned row can break a list endpoint, a batch job or a consumer for every user, long after the switch back.

**Messages.** "Switching traffic" moves load-balanced requests. Queue and topic consumers are not behind the load balancer: green's consumers join the consumer group as soon as green starts, taking a share of messages before any switch, and blue's keep consuming after it. Messages produced by green in a new format are read by blue. Scheduled jobs run in both colours unless something prevents it.

**Sessions and in-flight work.** Sessions in blue's heap exist nowhere else; at an instant switch every user is sent to instances that do not know them. Requests in flight on blue are cut off unless connections are drained.

**Warmth and capacity.** Green starts with cold just-in-time compilation, empty caches and unestablished connections; at an instant 100% switch its first minutes run at a fraction of steady-state throughput. And both colours exist at once: with 40 pods per colour and 20 database connections per pod, blue holds 800 and green wants another 800; if the database allows 1,000, green cannot fill its pools, or it starves blue.

**The timeline that makes it reversible** puts incompatible changes outside the window in which rollback may be needed:

```
release 41 (blue)        release 42 (green)                  release 43+
----------------------   ---------------------------------   -------------------------------
understands old schema   EXPAND before deploy: additive       CONTRACT: drop old column,
and old values only      schema only (new nullable column)    remove tolerance code - only
                         code: reads new+old, writes both     after 42 can no longer be
                         new enum value: readable, but        rolled back and no reader of
                         NOT yet written (flag off)           the old shape remains
                              |<---- rollback window ---->|
                              blue and green both correct on the same schema and data
```

### Diagnosis

To establish why switching back failed, and to audit future releases:

```bash
# 1. What did the migration change? Classify each statement as additive or destructive
git diff v41..v42 -- db/migration/
grep -nEi "DROP |RENAME |ALTER COLUMN .* (TYPE|SET NOT NULL)|ADD CONSTRAINT" db/migration/V42__*.sql

# 2. What does blue log when pointed at the new schema and data?
#    "ERROR: column \"delivery_notes\" does not exist"                      -> schema incompatibility
#    "java.lang.IllegalArgumentException: No enum constant ...OrderStatus.PARTIALLY_SHIPPED"
#                                                                           -> data incompatibility
```

```sql
-- 3. How much data did green write that blue cannot read?
SELECT status, count(*)
FROM   orders
WHERE  created_at >= timestamp '2026-11-28 14:00' AND status NOT IN
       ('PLACED','PAID','SHIPPED','DELIVERED','CANCELLED')
GROUP  BY status;

-- 4. Capacity: will two colours fit?
SELECT count(*) AS in_use, current_setting('max_connections')::int AS max FROM pg_stat_activity;
```

```bash
# 5. Is anything other than HTTP shared without being switched?
kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --describe --group orders-service --members
#    members from both blue and green hosts = both colours are consuming
kubectl -n prod get cronjob -l app=orders          # scheduled work per colour?
```

Also ask where session state lives (heap, sticky cookie, external store), how the switch is performed (DNS, which caches for its time-to-live; load-balancer weights; a service selector) and whether connection draining is configured. For the audit going forward: every release's migration and serialisation changes are classified in review, and a pipeline test runs version N−1 against the schema and data produced by version N (O12).

### Fix

**Immediate (the failed switch-back).** With blue unusable, the practical option is to fix forward on green: turn off the faulty behaviour by flag if one exists, or ship a patch. If blue must be restored, add back what blue needs (re-create the dropped column or a compatibility view, populate it) and repair the rows blue cannot read by mapping the new enum value to the nearest old one, recording the original for later. Tell users about the lost sessions; they must sign in again.

**Durable.**

1. Expand–contract for schema (mechanics of doing these online on large tables are in D40):

```sql
-- Release 42, EXPAND (runs before green starts; blue is unaffected by any of it)
ALTER TABLE orders ADD COLUMN fulfilment_state VARCHAR(32);          -- nullable, no rewrite
CREATE INDEX CONCURRENTLY ix_orders_fulfilment_state ON orders (fulfilment_state);

-- Release 42 code: writes BOTH status and fulfilment_state; reads fulfilment_state,
-- falling back to status when NULL. Backfill old rows in batches:
UPDATE orders SET fulfilment_state = status
WHERE  order_id IN (SELECT order_id FROM orders
                    WHERE fulfilment_state IS NULL ORDER BY order_id LIMIT 5000);

-- Release 44 or later, CONTRACT (only when no deployed or rollback-able version reads status)
ALTER TABLE orders DROP COLUMN status;
```

2. New values: readers first, writers later, and the write behind a flag.

```java
public enum OrderStatus {
    PLACED, PAID, SHIPPED, DELIVERED, CANCELLED,
    PARTIALLY_SHIPPED,                 // added in release 42; not written until the flag is on
    @JsonEnumDefaultValue UNKNOWN;     // any value this version does not know

    /** Tolerant mapping for database and message values. Never throws on a newer writer's value. */
    public static OrderStatus parse(String raw) {
        for (OrderStatus s : values()) {
            if (s.name().equals(raw)) return s;
        }
        return UNKNOWN;
    }
}

// Jackson: map unknown enum strings to the @JsonEnumDefaultValue constant instead of failing
ObjectMapper mapper = JsonMapper.builder()
        .enable(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_USING_DEFAULT_VALUE)
        .build();
```

Code that handles `UNKNOWN` must do something safe: display a generic state, skip an optimisation, never overwrite the stored raw value when saving the row back. The sequence is: release 41.1 ships the tolerant reader everywhere; release 42 can then write `PARTIALLY_SHIPPED` behind a flag; the flag goes on only after the switch has baked; rolling back behaviour is turning the flag off (O11), and rolling back the binary to 41.1 is safe because it tolerates the value.

3. Externalise sessions (a shared store such as Redis, or signed stateless tokens) and drain connections on the outgoing colour.

4. Warm, then shift by weight, with analysis. On an AWS Application Load Balancer:

```bash
# Slow start ramps new targets' share over the given period
aws elbv2 modify-target-group-attributes --target-group-arn "$GREEN_TG" \
  --attributes Key=slow_start.duration_seconds,Value=120

# 10% to green; repeat with 50/50 and 0/100 after each bake passes
aws elbv2 modify-listener --listener-arn "$LISTENER" --default-actions '[{
  "Type": "forward",
  "ForwardConfig": { "TargetGroups": [
    { "TargetGroupArn": "'"$BLUE_TG"'",  "Weight": 90 },
    { "TargetGroupArn": "'"$GREEN_TG"'", "Weight": 10 } ] } }]'
```

On Kubernetes with Argo Rollouts:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Rollout
metadata: { name: orders, namespace: prod }
spec:
  replicas: 40
  strategy:
    blueGreen:
      activeService: orders-active
      previewService: orders-preview          # green is reachable here for smoke tests and warm-up
      autoPromotionEnabled: false
      prePromotionAnalysis:
        templates: [{ templateName: smoke-and-warmup }]
      postPromotionAnalysis:
        templates: [{ templateName: error-rate-vs-previous }]
      scaleDownDelaySeconds: 3600             # keep blue for the rollback window
```

5. Consumers and jobs: decide explicitly. Either both colours are compatible consumers (the default requirement), or green's consumers and schedulers start disabled and are enabled at the switch by configuration, with blue's disabled at the same moment.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Blue/green, instant switch | Fast cut-over and fast switch back of request traffic; full pre-switch testing of green in production infrastructure | 2× capacity for the window; 100% exposure at once; cold start; shared state unaddressed | Monoliths, licensed or VM-based systems, releases needing a full smoke test before exposure |
| Blue/green with weighted shift | Adds gradual exposure and warm-up | Both colours serve for longer, so compatibility must hold in both directions | When the load balancer supports weights |
| Canary / rolling with analysis | Small blast radius, little extra capacity | Two versions coexist for longer; slower | Default for stateless services at scale (O09) |
| Expand–contract over several releases | Any release can be rolled back | More releases, temporary dual-write code, discipline to do the contract step | Always, for shared schemas |
| Separate database per colour with replication | True isolation of state | Data divergence and merge on switch back; rarely practical | Almost never; read-only systems |
| Feature flag for new behaviour | Roll back behaviour without redeploying | Flag debt (O11) | Any change that writes new shapes of data |

### How the fix itself can fail

- **The contract step never happens.** Old columns and dual writes accumulate. Guardrail: the contract migration is a tracked ticket created with the expand, with an owner and date.
- **The contract step happens too early**, while a version that needs the old column is still inside the rollback window or still deployed somewhere. Guardrail: an automated check of versions running in every environment before destructive migrations; destructive migrations in their own release.
- **Dual writes diverge.** Old and new columns disagree after a partial failure. Guardrail: write both in one transaction; reconciliation query during the transition.
- **The tolerant reader destroys information.** Blue reads `UNKNOWN`, then saves the row and writes `UNKNOWN` or a default back. Guardrail: keep and round-trip the raw value; tests for read-modify-write with unknown values.
- **Weighted shift with sticky sessions** leaves some users on blue for hours and others flipping between versions. Guardrail: shared sessions, and UI and API compatibility across versions.
- **Connection exhaustion with both colours up.** Guardrail: size pools for two colours, or use a connection pooler; check before the release.
- **The rollback window is shorter than detection time.** Blue is scaled down after ten minutes; the bug is found after twenty. Guardrail: set the window from historical time-to-detect; keep the old image deployable beyond it (O12).

### Follow-ups

**1.** *What is shared between blue and green?*
Everything outside the processes: the database and its schema, replicas, queues and topics including consumer-group membership and offsets, distributed caches and their key and value formats, object storage, search indexes, scheduled-job definitions and locks, feature-flag and configuration services, idempotency-key stores, and all third parties (a payment provider does not know about colours). Also quotas: connection limits, rate limits, licence counts. Not shared: heap state (sessions, local caches, in-flight requests), warmed runtime state, local disks. The practical exercise before adopting blue/green is to draw this list for the service and, for each shared item, state what happens when both versions use it at once and when the old version uses it after the new one has.

**2.** *How must schema changes be staged for the switch to be reversible?*
With expand–contract (also called parallel change). Before the release, apply only additive, backward-compatible changes: new nullable columns, new tables, new indexes built online, constraints added as not-yet-validated. The new version writes both old and new representations and reads the new with a fallback; a backfill brings old rows across. Only in a later release, after the previous version is beyond its rollback window and nothing reads the old shape, apply the destructive part: drop columns, tighten constraints, remove fallback code. A rename is therefore three steps (add, migrate, drop), never one statement. The schema at any moment must work for version N and N−1; migrations run as a separate pipeline step, not at application start (O13); online execution details are in D40.

**3.** *How do you handle data written by the new version?*
Make the old version able to live with it, before the new version writes it. Rules: readers are tolerant (ignore unknown fields, map unknown enum values to a safe default, preserve what they do not understand on write-back); new values and formats are introduced in two releases, reader first, writer second; the new write path is behind a flag that is turned on after the switch has baked, so the common rollback is flag-off with no incompatible data yet written. For data that has already been written when a rollback is needed, there are three choices: the old version tolerates it (the goal), a repair script maps it to an old-compatible form while preserving the original, or you fix forward. This N−1 data compatibility is the same requirement that makes any rollback safe (O12) and any pair of services independently deployable (O15).

**4.** *How do you warm green and move traffic?*
Before any user traffic: start green at full size, pass readiness checks that include dependencies, run smoke tests through the preview route, and warm it with synthetic or mirrored requests so compilation, connection pools and caches are populated (taking care that warm-up traffic does not create real side effects). Then shift by weight, not at once: 10%, 50%, 100% with a bake and automated comparison at each step, using load-balancer weights rather than DNS (which caches) and slow start so new targets ramp. Drain blue's connections with a deregistration delay long enough for in-flight requests. Keep blue running, scaled, for the rollback window; switching back is the same weighted operation in reverse. Check capacity in advance for the period when both colours hold connections.

**5.** *When is blue/green the wrong strategy?*
When its cost buys nothing. If changes are not backward compatible in data, blue/green gives an illusion of reversibility. If the service is large, doubling capacity for every release is expensive and may not fit quotas or database connection limits. If the workload is mostly consumers, stream processors or batch, there is no load balancer to switch. If connections are long-lived (WebSockets, streaming), the switch disconnects everyone. If what you want is limited exposure and statistical comparison, a canary gives that with a few extra instances (O09), and on an orchestrator a rolling update with surge gives most of the benefit for free. Blue/green fits best where an all-at-once switch is actually wanted: systems that cannot run two versions concurrently behind one endpoint, infrastructure or platform upgrades (a new cluster, a new runtime), and releases that need a full production-like verification before any user sees them.

### What a weak answer misses

- Blue/green switches request routing only; databases, queues, caches, jobs and third parties are shared and unswitched.
- Backward-compatible schema is half the requirement; the old code must also survive the rows and messages the new code wrote.
- Consumers in the green colour start working before the "switch".
- An instant 100% cut-over to cold instances is a self-inflicted load spike; weights and warm-up matter.
- The rollback window must be longer than the time it takes to notice a problem, and compatibility must hold for that whole window.

Related: D40 (online schema change mechanics), O09 (canary analysis), O11 (feature flags), O12 (rollback strategy and N−1 compatibility), O13 (where migrations run), O15 (independent deployability), C25 (Kubernetes rollout settings).
