# 05 — Questions: Cloud, Containers & Event-Driven Architecture (C01–C40)

**Self-test sheet. No answers here.**
Answers: `05-cloud-containers-eda-answers-part1.md` (C01–C10), `-part2.md` (C11–C20), `-part3.md` (C21–C30), `-part4.md` (C31–C40).

**How to use:** read the scenario, answer the ask out loud in 3–5 minutes, then take the follow-ups one at a time without looking ahead. Grade yourself against the Senior / Staff lines and the global rubric in `questions.md`.

**Areas under test:** SQS and SNS (C01–C06), Lambda (C07–C11), IAM and VPC (C12–C17), Docker and images (C18–C21), Kubernetes (C22–C32), service mesh (C33–C35), event-driven design (C36–C40).

---

## SQS and SNS

### C01 — The same message is processed three times

**Scenario.** A worker fleet consumes invoices from a standard SQS queue. Generating a PDF takes 40–120 s. The queue's visibility timeout is the default 30 s. Customers receive two or three copies of some invoices, and the `ApproximateReceiveCount` on many messages is above 3 even though no worker reports a failure.

**Ask.** Explain the redeliveries and design the consumer correctly.

**Follow-ups**
1. What does the visibility timeout do, and what happens when it expires during processing?
2. How do you handle processing times that vary by a factor of ten?
3. Standard queues can deliver duplicates even with a correct timeout. What follows from that?
4. What happens to in-flight messages when a worker is terminated by autoscaling?
5. Which metrics show this problem?

**Senior answer:** raises the visibility timeout above the processing time.
**Staff answer:** uses a heartbeat that extends visibility while working, makes the handler idempotent because delivery is at-least-once regardless, handles shutdown by releasing messages, and alarms on receive counts and age of oldest message.

### C02 — Two million messages in the dead-letter queue

**Scenario.** A malformed message type introduced by an upstream release failed every time. Without a dead-letter queue it had been cycling for days, consuming workers. A DLQ was added with `maxReceiveCount=1`; a 90 s database blip then sent 2 million perfectly good messages to the DLQ. Nobody was alerted. The DLQ's retention is four days.

**Ask.** Design poison-message handling and the DLQ lifecycle.

**Follow-ups**
1. How do you choose `maxReceiveCount`, and what should happen between attempts?
2. How do you distinguish a poison message from a failing dependency?
3. What is the redrive process, and what must be true of consumers for it to be safe?
4. What do you alert on?
5. How does retention interact with time already spent in the source queue?

**Senior answer:** sets a sensible receive count, alarms on DLQ depth, redrives after the fix.
**Staff answer:** separates transient from permanent failures (pause consumption when a dependency is down), uses back-off between receives, defines DLQ ownership and a runbook with redrive tooling, and accounts for retention clocks so messages do not expire silently.

### C03 — Strict ordering at 3,000 messages per second

**Scenario.** Account-ledger events must be processed in order per account. The team chose an SQS FIFO queue with a single message group ID "to be safe". Throughput is capped, one slow message blocks everything behind it, and a retry of a batch after 6 minutes created duplicates despite "exactly-once" FIFO semantics.

**Ask.** Explain FIFO queue semantics precisely and redesign for ordered throughput.

**Follow-ups**
1. What do message group IDs do to ordering and parallelism?
2. What are the throughput limits, and what raises them?
3. How does deduplication work, and where does it stop?
4. What happens to a group when one of its messages keeps failing?
5. When is a log-based stream the better choice?

**Senior answer:** uses the account ID as message group and enables high-throughput mode.
**Staff answer:** scopes ordering to the smallest necessary key, explains the deduplication window and why consumers must still be idempotent, plans for a blocked group (DLQ and its ordering consequences), and compares with a partitioned log for replay and throughput.

### C04 — Fan-out where one subscriber silently misses events

**Scenario.** An `OrderPlaced` SNS topic has six subscribers: four SQS queues, one Lambda and one HTTPS endpoint owned by a partner team. The HTTPS subscriber was down for three hours and never received those events. One SQS subscriber receives everything though it only needs 2% of messages, and a new subscriber in another account receives nothing.

**Ask.** Design durable fan-out.

**Follow-ups**
1. What does SNS do when a subscriber is unavailable, per protocol?
2. Why put a queue between the topic and every consumer?
3. How do filter policies work, and what are their limits?
4. What is needed for cross-account subscriptions?
5. How do you find out that a subscriber is losing messages?

**Senior answer:** subscribes queues, not endpoints, and uses filter policies.
**Staff answer:** makes every consumer durable (topic → queue → consumer) with a DLQ on the subscription, explains delivery retry policies, sets resource policies for cross-account, and monitors failed deliveries per subscription.

### C05 — Queue, topic, bus or stream?

**Scenario.** Four requirements arrive in one design review: (a) offload thumbnail generation from an API; (b) notify eight teams' services when a customer changes address; (c) ingest 50,000 clickstream events per second with replay for new analytics jobs; (d) route events from 30 SaaS integrations to different targets by content. The team wants to "standardise on one thing".

**Ask.** Choose a service for each and explain why one size does not fit.

**Follow-ups**
1. What are the essential differences between a queue, pub/sub topic, event bus and log?
2. Which needs replay, and which services can provide it?
3. What ordering does each requirement need?
4. Where does managed Kafka fit, and what does it cost to operate?
5. What would you standardise instead?

**Senior answer:** SQS, SNS+SQS, Kinesis or Kafka, and EventBridge respectively.
**Staff answer:** reasons from consumption model, retention, ordering, throughput and routing; standardises on patterns, envelopes and tooling rather than one transport; and weighs operating cost and team skill.

### C06 — The weekend outage that deleted the backlog

**Scenario.** A consumer service was broken from Friday evening until Wednesday morning. When it was fixed, the oldest messages were gone. Separately, the SQS bill tripled because 200 idle workers poll in a tight loop, and some producers fail with a message-too-large error when sending documents inline.

**Ask.** Explain each and set the queue configuration policy.

**Follow-ups**
1. What is the default retention period and the maximum, and how do you decide?
2. How do short and long polling differ in cost and latency?
3. How should large payloads be sent?
4. How does batching change cost and failure handling?
5. Which alarm would have caught the consumer outage on Friday?

**Senior answer:** raises retention, enables long polling, stores large payloads in object storage.
**Staff answer:** sets retention from the worst-case recovery time, uses long polling and batching, applies the claim-check pattern with lifecycle rules, and alarms on age of oldest message rather than queue depth alone.

---

## Lambda

### C07 — A Java Lambda with six-second cold starts

**Scenario.** A customer-facing API on Lambda (Java 21, Spring Boot, 1 GB memory, in a VPC) has a p50 of 60 ms and a p99 of 6 s. Cold starts happen on about 2% of requests, more after deploys and at the morning ramp.

**Ask.** Break down the cold start and give the options with their costs.

**Follow-ups**
1. What happens between an invocation with no warm environment and the handler running?
2. How does memory size affect start time?
3. What does SnapStart do, and what are its pitfalls?
4. What does provisioned concurrency do, and how is it sized?
5. When is the right answer "do not use Lambda for this"?

**Senior answer:** uses SnapStart or provisioned concurrency and trims initialisation.
**Staff answer:** measures init phases, reduces framework start-up, weighs SnapStart's restore hooks and uniqueness issues against provisioned concurrency's cost, considers a lighter runtime or containers, and ties the choice to the latency objective and traffic shape.

### C08 — One function starved every other function

**Scenario.** A queue-triggered Lambda scaled to 1,000 concurrent executions during a backlog. Other functions in the account, including the checkout API, were throttled. The scaled-out function also opened 1,000 connections to a database that allows 200.

**Ask.** Explain account concurrency and design limits for this function and its downstream.

**Follow-ups**
1. How do the account limit, reserved concurrency and provisioned concurrency relate?
2. How does a queue-triggered function scale, and how do you cap it?
3. What happens to messages when the function is throttled?
4. How do you protect the database?
5. How do you isolate critical functions from batch ones?

**Senior answer:** sets reserved concurrency and uses a database proxy.
**Staff answer:** budgets concurrency across the account, caps the event source's concurrency rather than relying on throttling, sizes downstream connections, separates accounts or reserves capacity for critical paths, and requests limit increases with evidence.

### C09 — One bad message, ten duplicates

**Scenario.** A Lambda processes SQS batches of 10. When one message fails, the function throws; the whole batch returns to the queue and the nine good messages are processed again, repeatedly. The function timeout is 60 s and the queue's visibility timeout is 30 s.

**Ask.** Fix batch failure handling and the timeout relationship.

**Follow-ups**
1. What does the service do with a batch when the function throws?
2. How does partial batch response work?
3. How should the visibility timeout relate to the function timeout, and why?
4. How do batch size and batching window affect latency, cost and blast radius?
5. What still requires idempotency?

**Senior answer:** returns failed item identifiers and sets the visibility timeout above the function timeout.
**Staff answer:** implements partial batch responses correctly (including the all-fail case), sets visibility to a multiple of the timeout, tunes batching against latency, configures a DLQ, and keeps handlers idempotent.

### C10 — A stream consumer stuck on one record

**Scenario.** A Lambda consumes a Kinesis stream with 20 shards. A record that always fails has blocked one shard for 14 hours: iterator age is climbing, and data on that shard is about to expire. The other 19 shards are fine.

**Ask.** Explain why a stream behaves differently from a queue and configure failure handling.

**Follow-ups**
1. Why does one record block the shard?
2. What do bisect-on-error, maximum retry attempts, maximum record age and on-failure destinations do?
3. What happens to ordering when you skip a record?
4. How do you raise throughput per shard?
5. What do you monitor?

**Senior answer:** configures retry limits and a failure destination.
**Staff answer:** explains ordered checkpointing per shard, bounds retries, isolates the bad record with bisection, reasons about ordering after skips, uses parallelisation with per-key order, and alarms on iterator age well inside the retention period.

### C11 — Is this workload right for Lambda?

**Scenario.** An API serving a steady 2,000 req/s, 24 hours a day, runs on Lambda and costs four times the estimate for containers. Another function, triggered by object uploads, writes its output to the same bucket and ran in a loop over a weekend. A third needs 25 minutes per job.

**Ask.** Give criteria for choosing Lambda, containers or batch, and fix each case.

**Follow-ups**
1. How does the cost model compare at steady high utilisation?
2. What are Lambda's hard constraints?
3. How do you prevent and detect recursive invocation?
4. What are the options for long-running jobs?
5. How do you make a migration between compute models cheap?

**Senior answer:** moves steady load to containers, separates buckets, uses a workflow or batch service for long jobs.
**Staff answer:** compares cost per request at real utilisation, lists limits (duration, payload, concurrency), designs triggers that cannot loop plus budget alarms, and keeps business logic independent of the compute wrapper.

---

## IAM and VPC

### C12 — From SSRF to the whole data lake

**Scenario.** An attacker used a server-side request forgery bug in a web application to call the instance metadata service, obtained the instance role's credentials and copied 30 TB from object storage. The role had `s3:*` on `*`. The same role is shared by eight applications.

**Ask.** Explain the attack path and the controls at each layer.

**Follow-ups**
1. How do instance credentials work, and what does the newer metadata service version change?
2. What should the role's policy have been?
3. Which guardrails limit damage even when a role is over-privileged?
4. How would you have detected the exfiltration?
5. How do you reduce privileges across 600 existing roles?

**Senior answer:** enforces the session-based metadata service and least-privilege policies.
**Staff answer:** layers controls (application fix, metadata hardening, per-workload roles, resource-scoped policies, endpoint and organisation policies restricting where credentials work), adds data-access anomaly detection, and runs a usage-based right-sizing programme.

### C13 — `AccessDenied`, and six places it could come from

**Scenario.** A service in account A must read objects from a bucket in account B encrypted with a customer-managed KMS key. The role has `s3:GetObject`. The call fails with `AccessDenied`. Four engineers have each "fixed" a different policy; it still fails.

**Ask.** Describe the policy evaluation logic and a systematic way to debug it.

**Follow-ups**
1. Which policy types take part in the decision?
2. How do identity-based and resource-based policies combine within one account and across accounts?
3. What does an explicit deny do?
4. What is required on the KMS key?
5. Which tools show where the denial comes from?

**Senior answer:** checks the role policy, bucket policy and key policy.
**Staff answer:** walks the evaluation order (organisation policies, resource policies, boundaries, session policies, identity policies), explains cross-account needing both sides, includes endpoint policies and key grants, and uses the decoded authorisation message, access analyser and audit logs.

### C14 — An access key in a public repository

**Scenario.** A developer committed a long-lived access key for a CI user with administrator rights. It was used within four minutes to launch 300 GPU instances in six regions. Meanwhile, a SaaS vendor asks you to create a role they can assume in your account, and Kubernetes pods authenticate with node credentials.

**Ask.** Handle the incident, then design credential management with no long-lived keys.

**Follow-ups**
1. What are the first steps, in order?
2. How should CI authenticate to the cloud?
3. What is the confused-deputy problem with third-party roles, and what prevents it?
4. How should pods get credentials?
5. What preventive and detective controls belong at the organisation level?

**Senior answer:** revokes the key, uses roles and federation.
**Staff answer:** contains (disable, revoke sessions, hunt for persistence), moves CI to OIDC federation with scoped roles, uses external IDs for vendors, gives pods their own identities, and applies organisation guardrails, secret scanning and budget alerts.

### C15 — The NAT gateway bill

**Scenario.** NAT gateway charges reached $40,000 a month. Flow logs show most bytes going to object storage, the container registry and other cloud APIs in the same region. There is one NAT gateway, in one zone, for the whole VPC; when that zone had a problem, private subnets in all zones lost outbound access.

**Ask.** Redesign egress for cost and availability.

**Follow-ups**
1. What exactly is billed on a NAT gateway?
2. What are gateway and interface endpoints, and what does each cost?
3. How should NAT gateways be placed across zones?
4. What does cross-zone data transfer add?
5. How do you control and audit egress to the internet?

**Senior answer:** adds VPC endpoints for cloud services and a NAT gateway per zone.
**Staff answer:** attributes traffic by destination, uses gateway endpoints where free and interface endpoints where volume justifies them, keeps traffic zonal, adds egress filtering, and tracks cost per service.

### C16 — "It times out" — security group, NACL, route or DNS?

**Scenario.** A new service in a private subnet cannot reach a database in another subnet: connections time out. Security groups "allow everything needed". A network ACL was recently tightened to allow inbound 5432 only. A function attached to the VPC also lost internet access.

**Ask.** Give a method for debugging connectivity in a VPC and explain both failures.

**Follow-ups**
1. How do security groups and network ACLs differ in statefulness and evaluation?
2. What must a stateless ACL allow for return traffic?
3. What does a timeout versus a refusal tell you?
4. Why does a VPC-attached function have no internet access by default?
5. Which tools show where packets are dropped?

**Senior answer:** checks security groups, ACLs and routes; knows ACLs are stateless.
**Staff answer:** works layer by layer (DNS, route, ACL both directions with ephemeral ports, security groups, host firewall, listener), uses flow logs and reachability analysis, and argues for security groups as the primary control with ACLs kept simple.

### C17 — The cluster ran out of IP addresses

**Scenario.** An EKS cluster in three /24 subnets cannot schedule new pods: `failed to assign an IP address to container`. Nodes have spare CPU and memory. The VPC's CIDR overlaps with two other VPCs the company now needs to connect.

**Ask.** Explain the address consumption model and plan the fix.

**Follow-ups**
1. How does the VPC CNI allocate addresses to pods and nodes?
2. What do prefix delegation and custom networking change?
3. How do you add address space to an existing VPC?
4. How do you connect networks with overlapping CIDRs?
5. What should IP planning look like for a platform with 50 clusters?

**Senior answer:** adds secondary CIDR ranges and enables prefix delegation.
**Staff answer:** explains per-node address warm pools and limits, puts pods in a separate non-routable range, uses private connectivity services for overlapping networks, and sets an organisation-wide address plan.

---

## Docker and images

### C18 — A 1.8 GB image and six-minute builds

**Scenario.** A Spring Boot service's image is 1.8 GB. Every code change rebuilds all layers; CI builds take six minutes; new nodes take 90 s to pull the image, delaying autoscaling. The Dockerfile copies the whole repository, runs the build inside a full JDK image and ships that image.

**Ask.** Restructure the build for size, cache efficiency and start-up time.

**Follow-ups**
1. How does layer caching work, and what invalidates it?
2. What does a multi-stage build change?
3. How should a Spring Boot application be layered?
4. What are the trade-offs of minimal base images?
5. How do you speed up image pulls on new nodes?

**Senior answer:** uses multi-stage builds, a JRE base and layered jars.
**Staff answer:** orders layers by change frequency, separates dependencies from application code, uses a minimal runtime with a debugging strategy, shares base layers across services, and reduces pull time with caching or lazy loading.

### C19 — The container ignores SIGTERM

**Scenario.** Every pod of one service takes exactly 30 s to terminate and drops in-flight requests. The Dockerfile uses `ENTRYPOINT sh -c "java $JAVA_OPTS -jar app.jar"`. Over days, the pods also accumulate hundreds of defunct processes from a helper script.

**Ask.** Explain process 1 semantics in a container and fix both problems.

**Follow-ups**
1. Why does the JVM never receive the signal?
2. What is special about PID 1 for signals and for orphaned processes?
3. Shell form versus exec form: what is the difference?
4. When do you need an init process?
5. How does this relate to the orchestrator's termination sequence?

**Senior answer:** uses exec form so the JVM is PID 1.
**Staff answer:** explains signal forwarding and default dispositions for PID 1, zombie reaping, `exec` in wrapper scripts, a minimal init where children are spawned, and verifies termination time as part of the deployment tests.

### C20 — Secrets in layers, root in containers

**Scenario.** A security review of 300 images finds: an npm token and a private key recoverable from intermediate layers although "deleted" in a later step; 85% of containers running as root; base images 14 months old with critical vulnerabilities; and no way to tell whether a running image was built by CI.

**Ask.** Define the container security baseline and how to enforce it.

**Follow-ups**
1. Why does deleting a file in a later layer not remove it?
2. How should build-time secrets be provided?
3. What does running as non-root with a read-only file system protect against?
4. How do you keep base images patched across 300 services?
5. How do you prove image provenance at deploy time?

**Senior answer:** uses build secrets, non-root users and image scanning.
**Staff answer:** explains layer immutability, uses secret mounts, enforces pod security settings by policy, automates base-image rebuilds, signs images and verifies signatures at admission, and rotates the exposed secrets.

### C21 — "It worked yesterday": the same tag, a different image

**Scenario.** A rollback to `myapp:1.4` deployed different code from what ran last week, because the tag had been pushed again. A new ARM node pool crashes pods with `exec format error`. And during an incident, nodes could not pull a public base image because of registry rate limits.

**Ask.** Make image references and supply reproducible and reliable.

**Follow-ups**
1. Tags versus digests: what should deployments reference?
2. How do multi-architecture images work?
3. What makes a build non-reproducible?
4. How do you remove dependence on public registries at run time?
5. What is your registry's own availability plan?

**Senior answer:** uses immutable tags or digests and multi-arch builds.
**Staff answer:** deploys by digest with tag immutability enforced, builds manifest lists, pins base images, mirrors external images into an internal registry with pull-through caching, and treats the registry as a tier-0 dependency.

---

## Kubernetes

### C22 — Pods are Pending while the cluster is 40% used

**Scenario.** During a scale-out, 60 pods stay `Pending`. Dashboards show cluster CPU usage at 40%. Events mention `Insufficient cpu`, `didn't match pod anti-affinity rules` and `volume node affinity conflict`. The cluster autoscaler adds nodes that do not help.

**Ask.** Explain how the scheduler decides and resolve each cause.

**Follow-ups**
1. What does the scheduler compare against node capacity?
2. How do affinity, anti-affinity and topology spread constraints restrict placement?
3. What is the volume conflict, and how is it avoided?
4. Why did the autoscaler add nodes that did not fit?
5. How do you right-size requests across hundreds of workloads?

**Senior answer:** knows scheduling uses requests, not usage; relaxes hard anti-affinity.
**Staff answer:** explains filter and score phases, prefers soft spread constraints, uses delayed volume binding, aligns autoscaler node groups with constraints, and runs a continuous right-sizing process.

### C23 — CPU throttling at 30% average utilisation

**Scenario.** A latency-sensitive service has `requests.cpu: 500m` and `limits.cpu: 1`. Average usage is 300m, yet p99 latency has periodic 80 ms spikes and the throttling metrics are high. A neighbouring team removed limits entirely and was then starved by a batch job on the same node.

**Ask.** Explain how requests and limits are enforced and set a policy.

**Follow-ups**
1. How is a CPU limit implemented, and why does throttling occur at low average usage?
2. What does a CPU request guarantee under contention?
3. What are the QoS classes?
4. Should latency-sensitive services have CPU limits?
5. How do multi-threaded runtimes make throttling worse?

**Senior answer:** raises or removes the limit and sets accurate requests.
**Staff answer:** explains quota per period versus shares, sets requests to real need and uses limits selectively, isolates noisy workloads by node pool or priority, and aligns runtime thread counts with the allocation. See also J20.

### C24 — A memory leak in one pod evicted twenty others

**Scenario.** One pod with no memory limit leaked until the node came under memory pressure. The kubelet evicted 20 pods, including replicas of a critical service that had requests far below their real usage. Other nodes then received the rescheduled pods and came under pressure too.

**Ask.** Explain eviction and OOM behaviour and prevent the spread.

**Follow-ups**
1. What is the difference between a container OOM kill and a node-pressure eviction?
2. How is the eviction order decided?
3. What should memory requests and limits be for critical workloads?
4. What do namespace quotas and limit ranges add?
5. How do you stop cascading evictions?

**Senior answer:** sets memory limits everywhere and requests equal to limits for critical pods.
**Staff answer:** explains kubelet eviction ranking by usage over request and priority, uses Guaranteed QoS and priority classes for critical services, enforces defaults by policy, reserves system memory, and spreads replicas so one node cannot remove a quorum.

### C25 — A bad release reached 100% of pods

**Scenario.** A release with a broken database migration rolled out to all 80 pods in six minutes. Readiness probes passed because the probe endpoint does not touch the affected code. Error rate went to 35%. Rollback took another 12 minutes.

**Ask.** Design a rollout that stops itself.

**Follow-ups**
1. What do `maxSurge`, `maxUnavailable`, `minReadySeconds` and the progress deadline control?
2. What can a readiness probe not tell you?
3. How does a canary with automated analysis work?
4. How do you make rollback fast, and when is rollback impossible?
5. How do schema changes fit into progressive delivery?

**Senior answer:** uses canary releases and better probes.
**Staff answer:** gates progress on service-level indicators with automatic abort, sizes steps and bake times, keeps the previous version warm, and decouples schema changes so every release is reversible. See also D40, O09–O15.

### C26 — A node upgrade took down the quorum

**Scenario.** A cluster upgrade drained nodes one after another. A three-replica consensus service lost two members at once and went unavailable. In another cluster, the upgrade stalled for two days because one deployment has a single replica and a disruption budget of `minAvailable: 1`.

**Ask.** Explain voluntary disruptions and configure both workloads correctly.

**Follow-ups**
1. What does a pod disruption budget protect against, and what does it not?
2. How should the budget be set for a quorum-based service?
3. Why did the single-replica budget block the drain, and what is the right setup?
4. How do readiness and budgets interact during a drain?
5. How should node upgrades be orchestrated in a large cluster?

**Senior answer:** adds a budget with `maxUnavailable: 1` and runs at least two replicas.
**Staff answer:** distinguishes voluntary from involuntary disruption, sets budgets from quorum arithmetic and spreads replicas across nodes and zones, forbids un-drainable configurations by policy, and uses surge upgrades with health gates.

### C27 — The autoscaler reacts four minutes too late

**Scenario.** A horizontal autoscaler targets 70% CPU. A traffic spike doubles load in 60 s; new capacity is serving after about four minutes, by which time requests have timed out. The service is I/O-bound, so CPU barely moves while latency climbs. Replica count also oscillates between 12 and 30 every few minutes.

**Ask.** Explain the control loop's delays and redesign the scaling.

**Follow-ups**
1. Where do the four minutes go?
2. What metric should an I/O-bound or queue-driven service scale on?
3. How do stabilisation windows and scaling policies prevent oscillation?
4. How do you handle spikes faster than any autoscaler?
5. What happens when horizontal and vertical autoscalers act on the same resource?

**Senior answer:** scales on a custom metric and tunes behaviour settings.
**Staff answer:** breaks down the delay (metric scrape, sync period, scheduling, node provisioning, image pull, start-up, readiness), scales on demand-side signals, keeps headroom or scheduled capacity for known peaks, and uses load shedding as the bridge.

### C28 — Spot capacity vanished and the node autoscaler made it worse

**Scenario.** 70% of nodes are spot instances of one type. A reclaim event removed 30% of cluster capacity in two minutes. Replacement nodes took five minutes. Meanwhile the consolidation feature of the node autoscaler was moving pods to cheaper nodes during peak hours, causing restarts.

**Ask.** Design the node layer for cost and resilience.

**Follow-ups**
1. How do you diversify spot capacity?
2. Which workloads belong on spot and which do not?
3. How do you handle the interruption notice?
4. How do you keep spare capacity available for fast scale-up?
5. How do you control consolidation and other voluntary disruption?

**Senior answer:** mixes instance types and keeps critical pods on on-demand nodes.
**Staff answer:** diversifies across types and zones, maintains an on-demand base sized for minimum service, handles interruption signals with graceful drain, uses low-priority placeholder pods for headroom, and restricts consolidation with budgets and schedules.

### C29 — A node died and its pods did not come back for five minutes

**Scenario.** A node lost network connectivity. Its Deployment pods were not replaced for more than five minutes. A StatefulSet pod on it was never replaced: it stayed `Terminating` and its volume would not attach elsewhere until an operator intervened.

**Ask.** Explain the node-failure timeline and why stateful pods behave differently.

**Follow-ups**
1. What are the steps and default timers from node failure to pod replacement?
2. How can the timeline be shortened, and what is the risk?
3. Why does a StatefulSet not replace the pod automatically?
4. What happens to the volume?
5. How should applications be designed so that this delay does not matter?

**Senior answer:** knows the default toleration delay and that StatefulSets need manual confirmation.
**Staff answer:** walks through heartbeat, taint and eviction timing, tunes tolerations per workload, explains at-most-one semantics and fencing for stateful pods and volumes, and relies on replica redundancy rather than fast rescheduling.

### C30 — A batch namespace starved production

**Scenario.** One cluster hosts 40 teams. A data team launched 3,000 batch pods; production deployments could not scale, the API server slowed, and a misconfigured job in the batch namespace scanned other teams' services over the pod network.

**Ask.** Design multi-tenancy for a shared cluster.

**Follow-ups**
1. What do resource quotas and limit ranges enforce?
2. How do priority classes and preemption work?
3. What is the default network posture between namespaces, and how do you change it?
4. What isolation does a namespace not provide?
5. When do you give a tenant its own cluster?

**Senior answer:** adds quotas, priority classes and network policies.
**Staff answer:** combines quotas, priorities and API fairness for resource isolation, default-deny networking, admission policy, node isolation for sensitive workloads, and defines criteria for separate clusters.

### C31 — The control plane is down. What still works?

**Scenario.** A buggy operator listed all pods in the cluster in a tight loop. The API server became unresponsive; etcd hit its storage quota and went read-only. For 50 minutes nothing could be deployed or scaled. Leadership asks why customer traffic was mostly unaffected, and why "mostly".

**Ask.** Explain what depends on the control plane at run time and how to protect it.

**Follow-ups**
1. What keeps running on nodes without the API server?
2. What stops working?
3. How does the API server protect itself from abusive clients?
4. What fills etcd, and how is it maintained?
5. What should controllers and operators do to be good citizens?

**Senior answer:** knows running pods continue while changes and scaling stop.
**Staff answer:** lists the degraded functions (endpoints updates, autoscaling, rescheduling, certificate rotation), uses priority and fairness with per-client limits, manages etcd compaction and quota, reviews operators for watch and cache usage, and plans for break-glass access.

### C32 — Should the database run in Kubernetes?

**Scenario.** A team wants to run PostgreSQL and Kafka on the cluster with operators to "avoid vendor lock-in and save money". The platform team has no dedicated database engineers. Requirements include a 15-minute recovery point, zone-failure tolerance and quarterly Kubernetes upgrades.

**Ask.** Make a recommendation and state what would have to be true for the other choice.

**Follow-ups**
1. What does a StatefulSet guarantee, and what remains the operator's job?
2. How do storage, zones and scheduling interact for stateful pods?
3. What happens to a stateful system during node and cluster upgrades?
4. How do backup, restore and failover get tested?
5. How do you compare total cost against a managed service?

**Senior answer:** prefers managed services unless there is strong expertise.
**Staff answer:** separates what Kubernetes provides from what the data system needs, evaluates operator maturity and day-2 operations, prices engineering time and risk, and defines conditions and a pilot for self-hosting.

---

## Service mesh

### C33 — The sidecar starts last and stops first

**Scenario.** With a sidecar proxy mesh: applications fail at start-up with connection refused when they call out before the proxy is ready; during shutdown, in-flight requests fail because the proxy exits before the application; and Kubernetes Jobs never complete because the proxy keeps running.

**Ask.** Explain the container lifecycle ordering problem and the fixes.

**Follow-ups**
1. What ordering guarantees exist between containers in a pod?
2. How do you make the application wait for the proxy at start?
3. How should shutdown be ordered?
4. How do native sidecar containers change this?
5. What are the alternatives to per-pod sidecars?

**Senior answer:** configures hold-until-ready and drain durations.
**Staff answer:** explains start and termination ordering, uses native sidecars where available, aligns drain timers with application shutdown, handles Jobs, and evaluates sidecar-less data planes.

### C34 — Enabling strict mTLS broke a third of traffic

**Scenario.** Mesh-wide strict mutual TLS was switched on in one change. Calls from workloads without sidecars, health checks from a legacy load balancer and a metrics scraper all began failing with resets. Error responses carry proxy flags nobody on call can interpret.

**Ask.** Plan the migration properly and explain how to debug mesh errors.

**Follow-ups**
1. What do permissive and strict modes do?
2. How do you find all plaintext callers before enforcing?
3. What does mTLS prove, and what must authorisation policy add?
4. How are workload certificates issued and rotated?
5. How do you read proxy response flags and access logs?

**Senior answer:** uses permissive mode first, then enforces namespace by namespace.
**Staff answer:** measures plaintext traffic from telemetry, enforces incrementally with exceptions that have owners and expiry, layers authorisation on identity, and trains on-call in proxy diagnostics.

### C35 — Do we need a service mesh at all?

**Scenario.** A proposal recommends a sidecar mesh for 3,000 pods to get mTLS, retries and traffic shifting. Estimated overhead: 0.2 vCPU and 150 MB per pod, a few milliseconds per hop, a new control plane to operate. Applications already have retries and timeouts in client libraries; with mesh retries added, a test showed nine attempts per request.

**Ask.** Evaluate the proposal.

**Follow-ups**
1. What does a mesh give that libraries do not, and the reverse?
2. How do you avoid stacked retries and conflicting timeouts?
3. What is the real cost at this scale?
4. What new failure modes does the mesh introduce?
5. What are the lighter alternatives?

**Senior answer:** lists benefits and overhead and recommends a pilot.
**Staff answer:** starts from the requirement (identity and encryption, uniform policy across languages), assigns each resilience concern to exactly one layer, prices resource and operational cost, considers sidecar-less or library-based options, and stages adoption with exit criteria.

---

## Event-driven design

### C36 — `OrderShipped` arrived before `OrderCreated`

**Scenario.** A consumer builds an order view from events on a 12-partition topic. Producers use a random key. Occasionally it sees `OrderShipped` before `OrderCreated`, or applies an older `AddressChanged` after a newer one. A retry topic for failed messages made it more frequent.

**Ask.** Explain where ordering is lost and design for the ordering you need.

**Follow-ups**
1. What ordering does a partitioned log guarantee?
2. How do keys, partition count changes and producer retries affect it?
3. How do retry topics and parallel consumers break order?
4. How does a consumer tolerate out-of-order and duplicate events?
5. When is global ordering needed, and what does it cost?

**Senior answer:** keys by order ID so events for one order share a partition.
**Staff answer:** scopes ordering to the aggregate, guards producers (idempotence, in-flight limits), makes consumers version-aware so stale events are ignored, handles retries without reordering, and plans for partition-count changes.

### C37 — A renamed field crashed five consumers

**Scenario.** The producer of `CustomerUpdated` renamed `phone` to `phoneNumber` and changed `age` from integer to string. Five consuming services failed to deserialise and stopped; two silently wrote nulls. There is no schema registry; schemas are Java classes copied between repositories.

**Ask.** Design schema management and evolution for events.

**Follow-ups**
1. What are backward, forward and full compatibility, and who can upgrade first under each?
2. Which changes are safe in Avro, Protobuf and JSON?
3. How do you make a breaking change?
4. Where is compatibility enforced?
5. What should consumers do with events they cannot read?

**Senior answer:** uses a schema registry with compatibility checks.
**Staff answer:** chooses a compatibility mode per topic based on who deploys first, enforces checks in CI and at the registry, handles breaking changes with new topics or versions and dual publishing, and defines consumer behaviour for unknown data.

### C38 — Event sourcing: the read model is behind, and rebuilding takes three days

**Scenario.** An event-sourced account service stores every change as an event and projects read models asynchronously. Users do not see their own changes for a few seconds. A bug in a projection requires a rebuild from 4 billion events, estimated at three days. Legal requires deletion of a customer's personal data, which is in immutable events.

**Ask.** Address each and say when event sourcing is worth its cost.

**Follow-ups**
1. How do you give users read-your-writes with asynchronous projections?
2. How do snapshots and parallel replay shorten rebuilds?
3. How do you change an event's structure years later?
4. How do you delete personal data from an append-only log?
5. Which domains justify event sourcing?

**Senior answer:** uses snapshots, versioned events and crypto-shredding.
**Staff answer:** offers consistency options per view, rebuilds new projections alongside old ones and switches, uses upcasting for old events, separates personal data or encrypts it per subject, and limits event sourcing to domains where history is the product.

### C39 — Nobody can draw the flow any more

**Scenario.** Forty services communicate by events. Placing an order triggers a chain across eleven services through choreography. A recent change caused two services to emit events in response to each other indefinitely. When an order is stuck, nobody can say where, and a new requirement to "cancel within five minutes" touches nine teams.

**Ask.** Diagnose the architecture and propose a way forward.

**Follow-ups**
1. What are the trade-offs between choreography and orchestration?
2. How do you prevent and detect event loops?
3. How do you make a business process observable end to end?
4. What kinds of events are there, and how does the choice affect coupling?
5. How do you introduce orchestration without a rewrite?

**Senior answer:** introduces an orchestrator for the order process and correlation IDs.
**Staff answer:** uses orchestration for processes with ordering, deadlines and compensation, keeps choreography for independent reactions, defines event ownership and catalogues, traces by process ID, and migrates one process at a time. See also D30.

### C40 — Replaying six months of events without re-sending six months of emails

**Scenario.** A new analytics consumer needs all order events from the last six months. The topic's retention is seven days. Another team replayed a topic last year to fix a bug, and the notification service sent 400,000 duplicate emails.

**Ask.** Design for replay as a normal operation.

**Follow-ups**
1. Where does history live when retention is short?
2. How do consumers distinguish replayed from live events?
3. Which consumers must never act on a replay, and how is that enforced?
4. How do you replay without disturbing live consumers?
5. What do log compaction and tiered storage offer?

**Senior answer:** archives events to object storage and replays into a separate topic.
**Staff answer:** keeps a durable archive as the source of history, replays to dedicated topics or consumer groups, separates state-building from side-effecting consumers with idempotency and replay flags, and rehearses replays regularly.
