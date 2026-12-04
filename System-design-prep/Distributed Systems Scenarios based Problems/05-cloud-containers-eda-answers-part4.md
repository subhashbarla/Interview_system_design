# 05 — Answers, Part 4: Cloud, Containers & Event-Driven Architecture (C31–C40)

Staff-level reference answers for `05-cloud-containers-eda-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## C31 — The control plane is down. What still works?

### The 60-second answer

Kubernetes separates the data plane from the control plane, and the data plane is level-triggered and autonomous: the kubelet keeps supervising the containers it already knows about, and kube-proxy (or the CNI's eBPF programs) keeps the last set of Service rules it programmed in the kernel. So existing pods kept serving for the full 50 minutes. "Mostly" is the part that depends on *change*: nothing could update EndpointSlices, so a pod that died or went unready stayed in rotation inside the cluster and a share of requests went to a dead address; the Horizontal Pod Autoscaler (HPA) could not add replicas; a failed node's pods could not be rescheduled; tokens and certificates that are issued through the API could not be renewed; and anything that restarted and needed to list state from the API came back empty. Two separate failures happened here: the API server was overloaded by an unpaginated, uncached LIST in a loop, and etcd exceeded its backend quota, raised the `NOSPACE` alarm and refused writes. I would protect the control plane with API Priority and Fairness (APF) so one client cannot take every seat, an etcd maintenance routine (compaction, defragmentation, alerts at 70–80% of quota), admission standards for operators (informers, not polling lists), and a rehearsed break-glass path that does not depend on the thing that is broken.

### Mechanism from first principles

**Why the data plane survives.** Every node component holds a local copy of the desired state it cares about and reconciles against it without asking again:

```
            CONTROL PLANE (down)                         NODE (still working)
  +-----------------------------------+        +--------------------------------------+
  | kube-apiserver  <--X-- everything |        | kubelet                              |
  |   |                               |        |   - pod specs held in memory         |
  |   v                               |        |   - restarts crashed containers      |
  | etcd (NOSPACE: reads+deletes only)|        |   - runs liveness/readiness probes   |
  | controller-manager (no leader     |        |   - CANNOT report status changes     |
  |   lease renewal -> stops acting)  |        | container runtime (containerd)       |
  | scheduler (same)                  |        |   - containers are plain processes   |
  +-----------------------------------+        | kube-proxy / CNI                     |
                                               |   - iptables/IPVS/eBPF rules stay    |
                                               |   - rules are FROZEN at last sync    |
                                               | CoreDNS pods: answer from the cache  |
                                               |   their informer built before outage |
                                               +--------------------------------------+
```

A container is a process in cgroups and namespaces; nothing in the kernel needs the API server for it to keep running. The kubelet's restart policy, probes and cgroup enforcement are local. kube-proxy translated EndpointSlices into kernel rules at its last successful sync; packets are forwarded by the kernel, not by kube-proxy.

**Why it is only "mostly".** The frozen state decays. Use illustrative numbers: a service with 40 pods, and during the 50 minutes 3 of them die for good (one node failure taking 2 pods, one pod evicted for disk pressure).

- The kubelet on the healthy nodes cannot tell anyone, and nobody is listening: the EndpointSlice controller runs in `kube-controller-manager`, which needs the API. The 3 dead pod IPs stay in every node's Service rules. kube-proxy does no health checking of its own, so 3/40 = 7.5% of new in-cluster connections to that service go to an address that does not answer. Without client retries or outlier detection that is a 7.5% error rate for that hop until the API returns.
- External traffic fares better when the cloud load balancer health-checks targets itself (it removes dead targets without Kubernetes), and worse when new targets must be registered by a controller that needs the API.
- A container that merely crashes is restarted in place by the kubelet with the same pod IP, so it recovers. A pod that fails its readiness probe is *not* removed from rotation, because readiness is acted on through the API.
- Load doubled at minute 20? HPA reads metrics and writes `scale` through the API. Replica count stays where it was.
- The node controller cannot mark a node `NotReady` or evict its pods; the scheduler cannot bind replacements. Lost capacity stays lost.
- A node that reboots comes back with a kubelet that has no source for its pod list (only static pods are on disk), so it runs nothing.

**Why one LIST loop can take down the API server.** A LIST of all pods with no `resourceVersion` is a consistent read. Historically that meant a quorum read from etcd of the whole `/registry/pods/` range, deserialisation of every object in the API server, conversion and re-serialisation to the client. (Newer versions can serve consistent lists from the watch cache — verify the `ConsistentListFromCache` state for your version — but the encode cost and memory remain.) With 30,000 pods at roughly 5 KB each, one response is about 150 MB on the wire and several times that in transient allocations. Ten of those in flight is gigabytes of garbage; the API server's garbage collector falls behind, latency rises for every other client, clients time out and retry, and the kubelets' status updates and controllers' leader-election renewals queue behind the lists. When leader election fails, the controller manager and scheduler stop acting even though the API is technically up.

**Why etcd went read-only.** A LIST does not write, so the loop did not fill etcd directly. etcd is a multi-version store on a B+tree file (bbolt): every write creates a new revision and old revisions are kept until *compaction*. Kubernetes drives compaction from the API server (every 5 minutes by default, `--etcd-compaction-interval`). Freed pages go to a free list inside the file; the file only shrinks on *defragmentation*. The default backend quota is 2 GB (`--quota-backend-bytes`; the etcd documentation advises not exceeding 8 GB). Three things typically combine in an incident like this: the operator was also writing (status patches or Events on every loop iteration); the unstable API server caused a storm of retries, Events and lease writes; and with API servers stalling or restarting, compaction ran late. When the file crosses the quota etcd raises `NOSPACE` cluster-wide and accepts only reads and deletes until an operator compacts, defragments and disarms the alarm. It never clears by itself.

### Diagnosis

Work from "which client" to "which resource" to "what state is etcd in". Most of this needs the API server's metrics endpoint or its audit log, so both must be shipped off-cluster *before* the incident.

1. **Who is calling?** From API server metrics:

```promql
topk(10, sum by (verb, resource, code) (rate(apiserver_request_total[5m])))
histogram_quantile(0.99, sum by (le, verb, resource)
  (rate(apiserver_request_duration_seconds_bucket{verb=~"LIST|GET"}[5m])))
sum by (flow_schema, priority_level) (rate(apiserver_flowcontrol_rejected_requests_total[5m]))
sum by (priority_level) (apiserver_flowcontrol_current_inqueue_requests)
```

The audit log names the offender. A buggy operator looks like thousands of entries per minute with the same `user.username` (`system:serviceaccount:<ns>:<sa>`), the same `userAgent`, `verb: list`, `requestURI: /api/v1/pods` with no `limit` and no `resourceVersion`.

2. **Is APF doing anything?** (needs a working API; the debug endpoints are served at the `exempt` level)

```bash
kubectl get flowschemas
kubectl get prioritylevelconfigurations
kubectl get --raw /debug/api_priority_and_fairness/dump_priority_levels
kubectl get --raw /debug/api_priority_and_fairness/dump_queues
```

If the operator's service account falls into the built-in `service-accounts` flow schema it shares the `workload-low` priority level with every other in-cluster workload client.

3. **etcd state** (on a control-plane host, with the etcd client certificates):

```bash
export ETCDCTL_API=3
E="--endpoints=https://127.0.0.1:2379 --cacert=/etc/kubernetes/pki/etcd/ca.crt \
   --cert=/etc/kubernetes/pki/etcd/healthcheck-client.crt \
   --key=/etc/kubernetes/pki/etcd/healthcheck-client.key"
etcdctl $E endpoint status --cluster -w table   # DB SIZE near quota; ERRORS column shows the alarm
etcdctl $E alarm list                           # memberID:... alarm:NOSPACE
# What is taking the space? Count keys per resource type:
etcdctl $E get /registry --prefix --keys-only | grep -v '^$' \
  | awk -F/ '{print $3}' | sort | uniq -c | sort -rn | head
```

API-side symptom of the alarm: every write fails with `etcdserver: mvcc: database space exceeded`. Metrics to graph: `etcd_mvcc_db_total_size_in_bytes` (file size), `etcd_mvcc_db_total_size_in_use_in_bytes` (live data; the gap is what defragmentation would reclaim), `etcd_server_quota_backend_bytes`, `etcd_disk_wal_fsync_duration_seconds`, and `apiserver_storage_objects` per resource.

4. **What degraded for customers?** Compare each Service's EndpointSlice addresses with pods that are actually running once the API is back, and look at connection-refused/timeouts per destination IP in client metrics during the window. That is the evidence behind "mostly".

### Fix

**Immediate mitigation, in order.**

1. Stop the offender without needing the API it is choking: delete or scale the operator if a request gets through at the `exempt` level (credentials in the `system:masters` group match the built-in `exempt` flow schema), otherwise stop its container on the node with `crictl stop`, or block it with a restrictive FlowSchema (below) the moment the API accepts writes.
2. Recover etcd (the sequence from the etcd maintenance guide):

```bash
rev=$(etcdctl $E endpoint status -w json | egrep -o '"revision":[0-9]*' | egrep -o '[0-9]+' | head -1)
etcdctl $E compact "$rev"            # drop history older than the current revision
etcdctl $E defrag --cluster          # blocks each member while it runs; do members one at a time if you can
etcdctl $E alarm disarm
etcdctl $E endpoint status --cluster -w table
```

3. If live data really is near the quota (not just history), delete the bulk: stale Events, orphaned custom resources, old Helm release Secrets. Deletes are allowed under `NOSPACE`. Only then consider raising `--quota-backend-bytes`.
4. Bring controllers back gradually and watch for the thundering herd: every informer in the cluster re-lists at once when the API returns.

**Durable fix 1 — isolate clients with APF.** Give untrusted or third-party operators their own small priority level so their concurrency is bounded and they queue against themselves.

```yaml
apiVersion: flowcontrol.apiserver.k8s.io/v1
kind: PriorityLevelConfiguration
metadata:
  name: third-party-operators
spec:
  type: Limited
  limited:
    nominalConcurrencyShares: 5     # small share of the server's total seats
    lendablePercent: 50             # others may borrow what it is not using
    limitResponse:
      type: Queue
      queuing:
        queues: 16
        handSize: 4
        queueLengthLimit: 20        # beyond this the client gets 429
---
apiVersion: flowcontrol.apiserver.k8s.io/v1
kind: FlowSchema
metadata:
  name: third-party-operators
spec:
  priorityLevelConfiguration:
    name: third-party-operators
  matchingPrecedence: 800           # lower number wins; must beat "service-accounts" (9000)
  distinguisherMethod:
    type: ByUser                    # each service account is its own flow -> fair queuing between them
  rules:
  - subjects:
    - kind: ServiceAccount
      serviceAccount: { name: "*", namespace: operators }
    resourceRules:
    - verbs: ["*"]
      apiGroups: ["*"]
      resources: ["*"]
      namespaces: ["*"]
      clusterScope: true
```

**Durable fix 2 — etcd hygiene.** Alert at 70% and 85% of quota on `etcd_mvcc_db_total_size_in_bytes`; schedule defragmentation one member at a time, followers first, when in-use is far below file size; cap Helm history (`helm upgrade --history-max 5`); move Events to their own etcd cluster on large clusters (`--etcd-servers-overrides=/events#https://events-etcd:2379`); keep large blobs out of ConfigMaps, Secrets and custom resources; set ResourceQuota `count/<resource>` object-count limits per namespace so no tenant can create a million objects.

**Durable fix 3 — operators that cache.** One LIST at start, then WATCH; read from the local cache thereafter. In Java with the fabric8 client:

```java
SharedIndexInformer<Pod> informer = client.pods().inAnyNamespace()
    .inform(new ResourceEventHandler<>() {
        @Override public void onAdd(Pod pod)                 { queue.add(key(pod)); }
        @Override public void onUpdate(Pod old, Pod pod)     { queue.add(key(pod)); }
        @Override public void onDelete(Pod pod, boolean unk) { queue.add(key(pod)); }
    }, 10 * 60 * 1000L);                       // resync from the local cache, not from the API

// Reconcile loop: reads never touch the API server.
List<Pod> pods = informer.getStore().list();
```

**Durable fix 4 — break-glass.** Documented, tested access that bypasses the normal path: host access to control-plane nodes (self-managed), `etcdctl` with certificates, a credential that lands in the `exempt` level, dashboards and audit logs stored outside the cluster, and deploy tooling that does not need the cluster to fix the cluster. On a managed control plane you cannot reach etcd; the equivalent is knowing the provider's limits, having the support escalation path, and being able to stop the offending workload from the node side.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| APF with dedicated levels for operators and tenants | One client cannot starve kubelets, leader election or other tenants | Configuration to maintain; a too-small level makes a legitimate operator slow | Always on shared clusters; default levels alone are not enough |
| Raising `--max-requests-inflight` (default 400) and the mutating limit (default 200) | More total concurrency | More memory and etcd load at peak; moves the cliff, does not remove it | Only with measured headroom on API server memory and etcd latency |
| Raising etcd quota towards 8 GB | Time before `NOSPACE` | Slower defragmentation, snapshots and member recovery | When live data legitimately grows; never as the response to churn |
| Separate etcd for Events | Event storms cannot fill the main store | Another cluster to run and back up | Large or multi-tenant clusters |
| Client-side resilience (retries, outlier detection, mesh) | Stale endpoints hurt less during an outage | Config and latency; retries need budgets (N26) | Services that must ride through control-plane outages |
| Fewer, larger clusters vs many small ones | Less to operate | Bigger blast radius for one bad operator | Split when tenants' operators cannot be trusted or reviewed |

### How the fix itself can fail

- **APF mis-sizing.** A FlowSchema with too high precedence or too broad a subject can capture kubelet or controller traffic and throttle the cluster's own machinery. Keep custom schemas narrow, never match `system:nodes` or the control-plane users, and watch `apiserver_flowcontrol_rejected_requests_total` after every change.
- **Defragmentation during an incident.** `defrag` blocks the member; defragmenting the leader or all members at once on a degraded cluster causes leader elections and a longer outage. One member at a time, check `endpoint health` between.
- **Disarming without reclaiming.** `alarm disarm` with the file still at quota re-raises the alarm on the next write.
- **Thundering herd on recovery.** Every controller re-lists; kubelets post status for every pod. Bring the API back behind APF, and expect a second wave of load. The node lifecycle controller reduces or stops evictions when a large fraction of nodes in a zone look unhealthy at once (`--unhealthy-zone-threshold`), which is what prevents a mass eviction after a long outage; do not disable it.
- **Informer memory.** A cluster-wide pod informer in every operator replica costs memory proportional to cluster size. Use label/field selectors, namespace-scoped caches or metadata-only informers.

### Follow-ups

**1.** Without the API server, everything that is a local reconciliation continues. The kubelet keeps running the pods it already has, restarts containers that exit according to `restartPolicy`, executes liveness, readiness and startup probes, enforces cgroup limits and performs node-pressure eviction. The container runtime keeps containers alive even if the kubelet itself restarts. kube-proxy or the CNI data plane keeps forwarding with the rules last programmed, so ClusterIP, NodePort and existing load-balancer paths work. CoreDNS answers from the Service and EndpointSlice data its informer cached. Already-mounted Secrets and ConfigMaps stay mounted. Established connections, including long-lived gRPC streams, are untouched. A sidecar mesh keeps its last pushed configuration (C35). Applications that do not call the Kubernetes API do not notice.

**2.** Everything that needs a write or a fresh read: creating, deleting, scaling and rolling out workloads; scheduling; HPA and cluster autoscaler decisions; EndpointSlice updates, so readiness changes and pod deaths do not change routing; node failure detection and eviction; Job and CronJob progress; admission webhooks; `kubectl` including `logs` and `exec`, which are proxied through the API server; leader election for any application using Lease objects (those applications may stop doing work when they cannot renew). Credentials are the slow-burning one: projected service account tokens are obtained through the TokenRequest API and refreshed by the kubelet before they expire (default lifetime one hour), kubelet client certificates rotate through the CertificateSigningRequest API, and external systems that validate a pod's token with TokenReview cannot do so. A 50-minute outage sits just inside the default token lifetime; a 90-minute one would start failing authentication to systems that check token expiry. Finally, anything that restarts and must list from the API (an ingress controller, a restarted CoreDNS pod, a rebooted node's kubelet) comes back with no state.

**3.** Three layers. First, a total cap on concurrent non-long-running requests: `--max-requests-inflight` and `--max-mutating-requests-inflight`. Second, APF (stable since v1.29) divides that total into priority levels by `nominalConcurrencyShares`; a FlowSchema classifies each request by user, group or service account, verb and resource into a level; within a level, requests are assigned to flows (by user or namespace) and shuffle-sharded into queues, so a noisy flow fills its own queues and others still get served. A request that cannot be queued gets HTTP 429 with `Retry-After`. LIST requests are charged more than one "seat" according to an estimate of how many objects they return, so wide lists consume their level's concurrency faster. The built-in configuration reserves levels for node traffic (`node-high`, `system`), leader election and controllers (`leader-election`, `workload-high`), and puts ordinary service accounts in `workload-low`. Third, per-request protections: request timeouts, pagination (`limit`/`continue`), response size limits on objects (about 1.5 MB per object from etcd's request limit). What APF does not do: it limits concurrency, not memory per request, and WATCH requests are only charged for their initial phase. An expensive LIST still costs what it costs when it is admitted.

**4.** What fills it: (a) revision history between compactions, which is proportional to write rate — status updates, Lease renewals, Events; (b) Events themselves, which are separate objects kept for one hour by default (`--event-ttl`), so a crash-looping deployment across thousands of pods generates a large rolling volume; (c) large objects — ConfigMaps and Secrets near the size limit, custom resources with big status fields, Helm storing every release revision as a Secret; (d) object count from operators that create a custom resource per item and never garbage-collect; (e) fragmentation, where the file stays large after deletes. Maintenance: the API server compacts periodically; you schedule defragmentation per member when `db_total_size` is much larger than `db_total_size_in_use`; you take regular snapshots (`etcdctl snapshot save`) and test restoring them; you alert on size against quota, on fsync and commit latency (etcd wants low-latency disks), and on leader changes. Recovery from `NOSPACE` is compact, defragment, disarm, in that order.

**5.** Use informers: one LIST and a WATCH per resource type per process, shared between controllers, with reads served from the local store. Never poll LIST in a loop. Narrow the cache with label and field selectors and namespaces; use metadata-only informers when only names and labels are needed. Let the client library handle watch bookmarks and resume from the last `resourceVersion` rather than re-listing. If a full list from the API is unavoidable, paginate with `limit` and prefer `resourceVersion=0` semantics (served from the API server's cache, possibly slightly stale) over a consistent read; be aware that how `limit` interacts with cache-served lists has changed across versions, so verify for yours. Use a rate-limited work queue with exponential back-off per item, honour 429 and `Retry-After`, and set client-side QPS and burst deliberately (client-go's defaults are low for a reason). Write only on change: compare before patching status, use server-side apply or patches rather than full updates, and do not emit an Event per reconcile. Bound what you create: owner references so garbage collection works, history limits, TTLs. Run with leader election so replicas do not duplicate work. The platform team's side of this is an admission review for operators that request cluster-wide list/watch, and a FlowSchema assigned at installation.

### What a weak answer misses

- "Running pods keep running" without the decay: endpoints frozen, so dead and unready pods stay in rotation; no autoscaling; no rescheduling.
- The credential clock: tokens and certificates issued through the API expire during a long outage.
- That the LIST loop and the etcd quota are two different mechanisms; a read loop does not fill etcd, write churn and missed compaction do.
- `alarm disarm` alone does nothing; compaction frees revisions, defragmentation frees file space, and both must precede it.
- Break-glass access and observability must not depend on the API server that is down.

Related: C22 (scheduler), C27 (HPA control loop), C29 (node failure timeline), C30 (multi-tenancy and API fairness), C35 (mesh control-plane outage), N09 (gateway down), N26 (retry amplification), N36 (metastable failure), N40 (cold start of everything), S32 (start-up dependency on a config server), S33 (stale service-discovery entries).

---

## C32 — Should the database run in Kubernetes?

### The 60-second answer

With no dedicated database engineers, I recommend managed PostgreSQL and managed Kafka, and keeping the cluster stateless. The reasoning is about who owns day-2 operations, not about whether Kubernetes can run stateful software — it can. A StatefulSet gives a pod a stable name and a stable volume; it does not give replication, failover, fencing, backup, point-in-time recovery, version upgrades or partition reassignment. Operators such as CloudNativePG and Strimzi automate most of that well, but an operator is automation for people who understand the failure modes, not a replacement for them: when a restore fails at 03:00 someone has to know what a timeline, a replication slot or an under-replicated partition is. The stated requirements make the gap concrete: a 15-minute recovery point needs continuous write-ahead-log (WAL) archiving that is monitored and restore-tested; zone tolerance needs replicas and volumes placed per zone; quarterly Kubernetes upgrades mean every database pod is restarted at least four times a year by a team that does not specialise in it. "Lock-in" and "saving money" should be priced: the managed premium against engineering time, on-call and the cost of one bad incident. I would state the conditions under which self-hosting becomes right, and offer a bounded pilot on a non-critical dataset to earn it.

### Mechanism from first principles

**What Kubernetes actually provides for state.**

```
StatefulSet "pg", replicas 3, serviceName "pg" (headless), volumeClaimTemplates: data
  pod pg-0  <->  PVC data-pg-0  <->  PV (EBS volume, zone a)   DNS: pg-0.pg.<ns>.svc.cluster.local
  pod pg-1  <->  PVC data-pg-1  <->  PV (EBS volume, zone b)
  pod pg-2  <->  PVC data-pg-2  <->  PV (EBS volume, zone c)

Guaranteed by the StatefulSet controller        NOT provided (the data system or its operator must do it)
  - stable ordinal identity and DNS name          - which pod is primary / leader
  - the same PVC re-attached to the same ordinal  - replication set-up and re-seeding a broken replica
  - at most one pod per identity                  - failover, fencing of the old primary, client redirection
  - ordered (or parallel) create/delete/update    - backup, WAL archive, point-in-time restore
  - partitioned rolling updates                   - quorum-aware restarts (wait for catch-up / in-sync replicas)
                                                  - major-version upgrades, schema of config changes, rebalancing
```

"At most one pod per identity" is the important guarantee and the reason a StatefulSet pod on an unreachable node is not replaced automatically (C29): Kubernetes cannot prove the old process is dead, and two PostgreSQL processes on one volume, or two brokers with one ID, is corruption. So the platform chooses unavailability over a possible split brain, and a human or a fencing-capable operator resolves it.

**Storage is zonal.** A block volume (EBS and equivalents) lives in one zone. A PersistentVolume carries node affinity for that zone, so the pod can only ever be scheduled there. Consequences:

- With `volumeBindingMode: Immediate` the volume is created before scheduling, possibly in a zone where the pod cannot fit; `WaitForFirstConsumer` delays provisioning until the scheduler has picked a node (C22).
- When zone a fails, `pg-0` cannot move. Zone tolerance therefore comes from the *data system's* replication to a replica that already exists in another zone, never from rescheduling.
- Capacity must exist per zone: if the only nodes with room are in zone b, `pg-0` stays `Pending`.

**The requirements, worked through.**

- *Recovery point of 15 minutes.* For PostgreSQL this is two different numbers. Against loss of the primary node or zone, the recovery point is the replication lag: zero with synchronous replication, typically under a second with asynchronous. Against loss of the whole cluster or a destructive mistake (`DROP TABLE`), it is the age of the newest WAL segment safely in object storage. PostgreSQL archives a segment when it fills (16 MB by default) or when `archive_timeout` forces a switch, so a 15-minute objective needs `archive_timeout` well below 900 s and an alert when the last successful archive is older than, say, 5 minutes. A silently failing archiver is the classic way to discover the recovery point is three weeks.
- *Zone failure.* PostgreSQL: three instances across three zones, at least one synchronous standby, automated promotion with fencing. Kafka: `replication.factor=3`, `min.insync.replicas=2`, producers with `acks=all`, brokers and KRaft controllers spread over three zones with rack awareness, so losing one zone leaves two in-sync replicas and a controller quorum of two out of three. (Kafka 4.0 removed ZooKeeper; new clusters are KRaft only.)
- *Quarterly upgrades.* Each upgrade replaces every node. For three PostgreSQL instances that is three pod restarts and at least one primary switchover per cluster per quarter — four planned failovers a year, each a few seconds of write unavailability and a full connection reset for clients (D20). For a 6-broker Kafka cluster it is six broker restarts, each of which must wait until the restarted broker has caught up and all partitions are back in sync before the next; with network volumes the data re-attaches in the same zone and catch-up is minutes, with local disks a replaced node means re-replicating the whole broker (at 2 TB per broker and 100 MB/s that is about 5.5 hours per broker, 33 hours for the cluster).

### Diagnosis

This is a decision, so "diagnosis" is the evidence I would collect before recommending.

1. **Requirements in numbers**: recovery point and recovery time per failure class (node, zone, region, operator error), data size and growth, write rate, latency objectives, compliance (encryption, audit, residency).
2. **Team capability, tested rather than asked**: can someone on the on-call rota today perform a point-in-time restore, re-seed a replica, resolve a stuck replication slot, reassign Kafka partitions, and explain what `min.insync.replicas` does to availability during a broker restart? If the answer is "the operator does that", the capability is not there.
3. **Operator maturity**: release cadence, supported upgrade paths, behaviour during node drain, how it fences, what it does when the Kubernetes API is unavailable (C31 — failover driven by an operator needs the API server), CVE history, who else runs it at this scale.
4. **Platform readiness**:

```bash
kubectl get storageclass -o custom-columns=NAME:.metadata.name,BINDING:.volumeBindingMode,EXPAND:.allowVolumeExpansion,RECLAIM:.reclaimPolicy
kubectl get nodes -L topology.kubernetes.io/zone          # capacity per zone
kubectl get pdb -A                                        # are disruption budgets in use at all?
kubectl get pv -o custom-columns=NAME:.metadata.name,ZONE:.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0]
```

What I want to see: `WaitForFirstConsumer`, `allowVolumeExpansion: true`, `reclaimPolicy: Retain` for database classes, a node upgrade process that respects PodDisruptionBudgets (C26), and dedicated node pools with taints for data workloads.

5. **Cost model** with real inputs (follow-up 5).
6. **History**: how did the last three stateful incidents go, and how long did the last restore test take? If there has never been a restore test, that answers the question.

### Fix

**Recommended design.** Managed PostgreSQL (multi-zone, automated backups with point-in-time recovery) and managed Kafka for production. Reduce lock-in where it is cheap: standard PostgreSQL features only, standard Kafka protocol and client configuration, schemas and topics declared as code, logical backups exported regularly to your own bucket, and a documented migration path (logical replication for PostgreSQL, MirrorMaker 2 for Kafka). That makes the exit a project rather than a rewrite, which is the realistic meaning of "avoiding lock-in".

**What would have to be true for self-hosting.** (a) At least two engineers with production database operations experience, and an on-call rota that includes them; (b) a mature operator, pinned and upgraded deliberately; (c) dedicated, tainted node pools in three zones with capacity headroom per zone; (d) automated restore tests with measured recovery point and time; (e) a reason that outweighs the cost — hundreds of instances where automation pays for itself, a managed service that does not offer a required extension or version, data-residency or on-premises constraints, or a price difference that is large at your scale.

**Pilot.** One non-critical PostgreSQL cluster and one non-critical Kafka cluster, for a quarter, with exit criteria: one Kubernetes upgrade completed with no unplanned unavailability, one zone-loss game day, one point-in-time restore within the objective, and on-call handled by the owning team.

If self-hosting is chosen, this is the shape (CloudNativePG; field names are from its v1 API — verify against the operator version you install, in particular the backup section, which newer releases move to a plugin):

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: orders-pg
spec:
  instances: 3
  storage:
    storageClass: gp3-wffc            # WaitForFirstConsumer, Retain, expansion enabled
    size: 500Gi
  affinity:
    podAntiAffinityType: required
    topologyKey: topology.kubernetes.io/zone     # one instance per zone
    nodeSelector: { workload: data }
    tolerations:
    - { key: workload, operator: Equal, value: data, effect: NoSchedule }
  postgresql:
    synchronous: { method: any, number: 1 }      # zero loss on single node/zone failure
    parameters:
      archive_timeout: "5min"                    # bounds the WAL-archive recovery point
  backup:
    barmanObjectStore:
      destinationPath: s3://corp-pg-backups/orders-pg
      wal: { compression: gzip }
    retentionPolicy: "30d"
```

Kafka on Strimzi, the parts that carry the zone and upgrade requirements:

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: events
  annotations:
    strimzi.io/kraft: enabled
    strimzi.io/node-pools: enabled
spec:
  kafka:
    rack:
      topologyKey: topology.kubernetes.io/zone   # sets broker.rack; replicas spread across zones
    config:
      default.replication.factor: 3
      min.insync.replicas: 2
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
    listeners:
    - { name: tls, port: 9093, type: internal, tls: true }
```

Storage, replica counts and roles are declared in `KafkaNodePool` resources. Strimzi restarts brokers one at a time and checks that a restart will not take partitions below `min.insync.replicas`; its Drain Cleaner component turns node-drain evictions into operator-controlled restarts. Strimzi generates a disruption budget for its brokers itself; the generic guard, for any quorum system you deploy without such an operator, looks like this (Strimzi resource versions and labels change between releases — verify for yours):

```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: { name: events-kafka }
spec:
  maxUnavailable: 1
  selector: { matchLabels: { strimzi.io/cluster: events, strimzi.io/broker-role: "true" } }
```

Note that CloudNativePG does not use a StatefulSet at all — it manages pods and claims directly because StatefulSet semantics (ordinal order, no notion of primary) fit a database poorly. That is itself evidence for follow-up 1.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Managed PostgreSQL / Kafka | Backups, failover, patching and storage handled; a support contract; team stays on product work | Price premium; limited superuser, extensions and versions; provider-specific operations and limits | Default without database specialists; small number of clusters |
| Operator on Kubernetes | One deployment model; full control of versions and configuration; portable across clouds and on-premises | You own every incident; coupling to cluster upgrades; operator is another critical component | Specialists available; many clusters; requirements a managed service cannot meet |
| Self-hosted on VMs (no Kubernetes) | Removes orchestration coupling; decades of established practice | Separate automation stack; slower provisioning | Very large or latency-critical databases with a dedicated team |
| Hybrid: managed for systems of record, in-cluster for caches and ephemeral environments | Savings and speed where loss is tolerable | Two models to understand | Common, pragmatic end state |
| Distributed SQL / serverless offerings | Built-in multi-zone consensus, less failover machinery | Different performance profile and cost model; migration effort | When zone or region tolerance is the dominant requirement |

### How the fix itself can fail

- **Managed is not hands-off.** You still own schema changes (D40), connection management (S16), parameter tuning, capacity, major-version upgrades and the failover behaviour of clients (D20). Maintenance windows still restart the database. Guardrail: the same game days as for self-hosting.
- **Managed limits arrive late.** Connection caps, storage or IOPS ceilings, partition-count limits per broker, missing extensions. Guardrail: check limits against the three-year growth forecast before committing.
- **Self-hosted: backups that do not restore.** WAL archiving fails quietly; base backups succeed but the chain has a gap. Guardrail: alert on age of last archived WAL and run an automated restore to a scratch cluster on a schedule, reporting achieved recovery point and time.
- **Self-hosted: upgrade automation that ignores quorum.** A node pool upgrade with a short drain timeout force-deletes pods and takes two brokers down together (C26). Guardrail: disruption budgets, drain timeouts longer than the worst catch-up, and upgrade gates on under-replicated partitions and replication lag.
- **Operator as a single point of failure.** If the operator is down or the API server is unavailable, there may be no automated failover. Guardrail: know which behaviours need the operator, and run it highly available.
- **Volume reclaim.** A `Delete` reclaim policy plus an accidental deletion of the custom resource deletes the data. Guardrail: `Retain`, deletion protection, backups in a different account.

### Follow-ups

**1.** A StatefulSet guarantees identity and attachment: pods named by ordinal, a stable DNS record per pod through a headless Service, one PersistentVolumeClaim per pod from `volumeClaimTemplates` that is re-bound to the same ordinal on every reschedule and is not deleted when the pod or (by default) the StatefulSet is deleted, at most one running pod per ordinal, ordered or `Parallel` pod management, and rolling updates in reverse ordinal order with an optional `partition` to hold back lower ordinals for a canary. Everything that makes it a database remains the operator's job: bootstrapping replicas from a base backup, configuring replication, deciding and enforcing who is primary, fencing a primary that is partitioned away, updating the Service that clients use to find the primary, taking and verifying backups, archiving WAL, restoring to a point in time, minor and major version upgrades, resizing volumes, rotating certificates and credentials, rebalancing Kafka partitions when brokers are added, and restarting members in an order and at a pace that keeps quorum. The StatefulSet's readiness-gated rolling update is the only protection it offers, and readiness means "this pod answers", not "the cluster can afford to lose the next pod".

**2.** Volumes are zonal, so a stateful pod is pinned to its volume's zone for life. Use a StorageClass with `WaitForFirstConsumer` so the volume is created where the scheduler placed the pod, after it has applied topology spread and anti-affinity; with immediate binding the volumes may all be created in one zone or in a zone without capacity, producing `volume node affinity conflict` (C22). Spread replicas with a required anti-affinity or `topologySpreadConstraints` on `topology.kubernetes.io/zone`, and tell the data system about zones (Kafka `broker.rack`, synchronous standby placement) so replicas of the same data are not co-located. Keep node capacity in every zone, because the autoscaler must add a node in the specific zone of the volume; use one node group per zone so it can. Local NVMe volumes are faster and cheaper but die with the node, which turns every node replacement into a full re-replication, so they suit systems designed for it and teams that understand the rebuild time. Volume expansion works online for most CSI drivers but shrinking does not; attach limits per node cap how many volumes can share a node.

**3.** A node upgrade is a sequence of drains. Each drain evicts the stateful pod, which must shut down cleanly, detach its volume, be rescheduled in the same zone, re-attach and recover. For PostgreSQL a replica restart is invisible; evicting the primary requires a switchover first, which a good operator performs as a controlled promotion of a caught-up standby (seconds of write unavailability, all client connections dropped). For Kafka each broker restart moves partition leadership away and back; the next restart must wait until under-replicated partitions return to zero, otherwise two members of some partition's in-sync set are down and producers with `acks=all` fail. Disruption budgets (`maxUnavailable: 1`) stop the drain from evicting a second member, but only for voluntary evictions and only if the drain is not forced on timeout. Cluster (control-plane) upgrades add API deprecations and operator compatibility: the operator version must support the new Kubernetes version before the upgrade, so the order is operator, then control plane, then nodes. Budget for it: four upgrades a year, each touching every data pod once, is the baseline operational load.

**4.** By doing them on a schedule, automatically, and measuring. Backup: a daily job restores the latest base backup plus WAL into a scratch cluster, to a target time chosen at random within the retention window, runs integrity checks and a row-count or checksum comparison, and publishes achieved recovery point (now minus last recoverable transaction) and recovery time. Alert when the job fails or exceeds objectives. Failover: game days that kill the primary pod, cordon and drain its node, block a zone with network policy or by scaling a zone's node group to zero, and fill a disk; measure detection time, promotion time, client recovery time and data loss. Kafka: kill a broker under load and verify no acknowledged message is lost and consumers continue; lose a zone and verify controller quorum. Also test the unglamorous paths: restoring into a new cluster when the original custom resource is gone, restoring with the operator at a newer version than the backup, and restoring credentials and extensions. A recovery point objective that has never been measured is a hope.

**5.** Compare total cost of ownership, not instance prices. Managed side: the service bill, including storage, IOPS, backup storage, cross-zone traffic and support. Self-hosted side: compute and storage (usually lower), plus headroom per zone, plus backup storage, plus the engineering cost — building and maintaining automation, upgrades, incident response, on-call, training — plus risk, priced as expected incident cost. An illustrative calculation with stated assumptions: if the managed premium is 40% on an infrastructure cost of $25,000 a month, the premium is $10,000 a month, $120,000 a year. Two database-capable engineers spending half their time on this at a loaded cost of $220,000 each is $220,000 a year, before on-call. Self-hosting loses until the estate is several times larger or the engineers already exist for other reasons. Then add one incident: four hours of outage or a missed recovery point on the system of record usually exceeds a year of premium. The honest comparison also includes opportunity cost (what those engineers would otherwise ship) and exit cost (how hard is it to leave the managed service; with standard PostgreSQL and Kafka protocols, moderate).

### What a weak answer misses

- Treating "StatefulSet" and "operator" as equivalent to "database operations solved"; not listing what remains.
- Zonal volumes: zone tolerance comes from replication, not rescheduling.
- Two different recovery points (replica lag versus WAL archive age) and the need to alert on archive age.
- The coupling between Kubernetes upgrade cadence and database restarts, and the arithmetic of catch-up time.
- Pricing engineering time and risk; stating explicit conditions and a pilot for the opposite decision.

Related: C22 (volume node affinity), C26 (disruption budgets and quorum), C29 (StatefulSet pods on failed nodes), C31 (operators depend on the API server), D16–D20 (replication, failover, client behaviour), D26 (do we need it at all), D37 (a cache that became a system of record), D40 (online schema change), S16 (connection counts).

---

## C33 — The sidecar starts last and stops first

### The 60-second answer

All three symptoms come from one fact: before native sidecars, a sidecar was just another entry in `spec.containers`, and Kubernetes gives ordinary containers no readiness ordering at start, sends them all the termination signal at the same time, and considers a pod finished only when every container has exited. So the application can run before the proxy is listening while its traffic is already redirected to the proxy's port (connection refused); at shutdown the proxy drains for a few seconds and exits while the application is still finishing requests that need the network; and a Job's proxy never exits, so the pod never completes. The classic mitigations are per-symptom: hold the application until the proxy is ready (`holdApplicationUntilProxyStarts`, implemented with a `postStart` hook), make the proxy outlive the application (`terminationDrainDuration`, `EXIT_ON_ZERO_ACTIVE_CONNECTIONS`), and have Jobs call the proxy's `/quitquitquit` endpoint. The structural fix is Kubernetes native sidecars — init containers with `restartPolicy: Always`, stable in v1.33 — which start before the main containers, stop after them and do not block Job completion. Longer term, a sidecar-less data plane (Istio ambient, Cilium) removes the problem class.

### Mechanism from first principles

**Why "connection refused" rather than a direct connection.** Mesh injection adds an init step (`istio-init` or the Istio CNI plugin) that installs iptables rules in the pod's network namespace: outbound TCP is redirected to the proxy's port 15001, inbound to 15006. Those rules exist from the moment the pod's network is set up. If the application calls out before Envoy is listening on 15001, the kernel finds no listening socket at the redirect target and answers with a reset; the application sees `ECONNREFUSED` for a destination that is perfectly healthy.

**Start ordering of ordinary containers.** The kubelet starts the containers in `spec.containers` in list order, but it only waits for each container to be *created and started* — plus completion of its `postStart` hook — not for it to be ready. Envoy needs to start, connect to the control plane and receive listeners and clusters over xDS, typically one to a few seconds. A JVM that opens a database pool in a static initialiser may be slower than that; a Go binary or a shell script almost never is.

```
Classic sidecar (both in spec.containers)                 Native sidecar (proxy in initContainers, restartPolicy: Always)

t=0     iptables rules installed                           t=0     iptables rules installed
t=0.1   app starts            proxy starts                 t=0.1   proxy starts
t=0.3   app: connect() -> RST  (15001 not listening)       t=1.8   proxy startupProbe passes -> "started"
t=1.8   proxy ready                                        t=1.8   remaining init containers run (with network)
                                                           t=2.0   app starts; proxy is ready

SIGTERM to pod                                             SIGTERM to pod
t=0     app gets TERM        proxy gets TERM               t=0     app gets TERM; proxy keeps running
t=5     proxy exits (drain duration 5s)                    t=20    app exits
t=5-20  app still finishing requests: outbound calls       t=20    proxy gets TERM, drains, exits
        fail, inbound responses cannot be delivered         all inside terminationGracePeriodSeconds
t=20    app exits
```

**Termination of ordinary containers.** On pod deletion the kubelet runs each container's `preStop` hook and then sends SIGTERM, for all containers concurrently; after `terminationGracePeriodSeconds` (default 30 s) it sends SIGKILL. Istio's agent, on SIGTERM, tells Envoy to drain — stop accepting new inbound connections and let existing ones complete — and exits after `terminationDrainDuration`, default 5 s. An application that takes 20 s to finish in-flight work therefore has 15 s with no network: its outbound database and HTTP calls fail, and inbound requests still in progress lose their response path. Separately, endpoint removal is asynchronous (C19, S03), so new requests keep arriving for a short time after SIGTERM; if the proxy has already stopped accepting, those fail too.

**Jobs.** The Job controller counts a pod as succeeded when the pod phase is `Succeeded`, which requires every container to have terminated with exit code 0. The batch container exits; Envoy is a server and never does. The pod shows `1/2 NotReady` with the main container `Completed`, forever, and with `activeDeadlineSeconds` it is eventually marked failed.

**Init containers.** A fourth symptom the scenario does not mention but the mechanism predicts: init containers run before any ordinary container, so before the classic sidecar exists, but after the redirect rules are installed. An init container that calls the network (a schema migration, a secrets fetch) is blackholed.

### Diagnosis

1. **Confirm which container started first and when.**

```bash
kubectl get pod $POD -o jsonpath='{range .status.containerStatuses[*]}{.name}{"\t"}{.state.running.startedAt}{"\t"}{.ready}{"\n"}{end}'
kubectl logs $POD -c app --timestamps | head -20        # "Connection refused" in the first second or two
kubectl logs $POD -c istio-proxy --timestamps | grep -m1 -i "ready"   # when Envoy became ready
```

The hypothesis is right when the application's first failed connection precedes the proxy's readiness line, and the same call succeeds seconds later.

2. **See how the proxy was injected.**

```bash
kubectl get pod $POD -o jsonpath='{range .spec.initContainers[*]}{.name}{"\t"}{.restartPolicy}{"\n"}{end}'
kubectl get pod $POD -o jsonpath='{.spec.containers[*].name}'
kubectl get pod $POD -o jsonpath='{.metadata.annotations.proxy\.istio\.io/config}'
```

`istio-proxy   Always` under `initContainers` means a native sidecar. `istio-proxy` as the first entry of `containers` with a `postStart` hook means hold-until-ready is on; as a later entry with no hook means neither.

3. **Shutdown.** Delete a pod under load and compare timestamps: the proxy's last log line against the application's last request log. Client-side errors during rollouts are `503` with response flag `UF` or `UC`, or connection resets, concentrated in the seconds after each pod's termination starts. Check `terminationGracePeriodSeconds`, the proxy's drain setting and the application's own shutdown time:

```bash
kubectl get pod $POD -o jsonpath='{.spec.terminationGracePeriodSeconds}'
kubectl get events --field-selector involvedObject.name=$POD      # Killing ... , or "FailedKillPod" / exceeded grace period
```

4. **Jobs.** `kubectl get pods -l job-name=$JOB` shows `NotReady 1/2`; `kubectl get pod ... -o jsonpath='{.status.containerStatuses[*].state}'` shows the main container `terminated` with `exitCode: 0` and `istio-proxy` `running`.

5. **Platform facts.** `kubectl version` for the server version (native sidecars are enabled by default from v1.29 and stable in v1.33), and the mesh's injection setting (`ENABLE_NATIVE_SIDECARS` on istiod).

### Fix

**Immediate mitigation with classic sidecars.** Per workload, by annotation, or mesh-wide in `meshConfig.defaultConfig`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: checkout }
spec:
  template:
    metadata:
      annotations:
        proxy.istio.io/config: |
          holdApplicationUntilProxyStarts: true     # default is false
          terminationDrainDuration: 25s             # default 5s; fixed-length drain
          # alternative to a fixed drain: exit when connections reach zero
          # proxyMetadata:
          #   EXIT_ON_ZERO_ACTIVE_CONNECTIONS: "true"
    spec:
      terminationGracePeriodSeconds: 40             # > preStop + app shutdown + margin
      containers:
      - name: app
        image: registry.example.com/checkout@sha256:...
        lifecycle:
          preStop:
            exec: { command: ["sleep", "5"] }       # let endpoint removal propagate before the app stops accepting
```

`holdApplicationUntilProxyStarts` makes the injector place the proxy first in `containers` and give it a `postStart` hook that blocks until Envoy is ready; because the kubelet waits for a `postStart` hook before starting the next container, the application starts afterwards. `EXIT_ON_ZERO_ACTIVE_CONNECTIONS` makes the agent wait a minimum drain period (`MINIMUM_DRAIN_DURATION`, default 5 s) and then exit when Envoy reports no active connections, instead of a fixed timer.

Timer alignment, with the scenario's shape: `preStop` sleep 5 s + application graceful shutdown up to 20 s = 25 s; the proxy must live at least that long, and the grace period must exceed it: 40 s leaves 15 s of margin. If the grace period is shorter than the sum, SIGKILL cuts everything off and the tuning is meaningless.

**Jobs with classic sidecars.** The batch process tells the proxy to exit when it is done:

```yaml
containers:
- name: batch
  image: registry.example.com/report@sha256:...
  command: ["/bin/sh", "-c"]
  args:
  - |
    /app/run-report; rc=$?
    curl -fsS -X POST http://127.0.0.1:15020/quitquitquit || true
    exit $rc
```

Use a `trap` so the call also happens on failure paths. This is a workaround with a dependency on the proxy's port and on `curl` being in the image.

**Durable fix: native sidecars.** In Kubernetes, a container in `initContainers` with `restartPolicy: Always` is a sidecar: it starts in init order, the kubelet waits for it to be *started* (its `startupProbe` passes) before continuing, it keeps running alongside the main containers, it is terminated only after they have stopped, and it does not prevent a Job's pod from completing. Generic form:

```yaml
spec:
  initContainers:
  - name: proxy
    image: registry.example.com/proxy@sha256:...
    restartPolicy: Always            # this line makes it a sidecar
    startupProbe:
      httpGet: { path: /healthz/ready, port: 15021 }
      periodSeconds: 1
      failureThreshold: 30
  - name: migrate                    # ordinary init container: runs after the proxy is up, so it has network
    image: registry.example.com/migrate@sha256:...
  containers:
  - name: app
    image: registry.example.com/checkout@sha256:...
```

With Istio you do not write this by hand; istiod injects the proxy this way when `ENABLE_NATIVE_SIDECARS` is in effect. Current Istio documents the default as `auto` (older releases defaulted to off and needed `values.pilot.env.ENABLE_NATIVE_SIDECARS=true`); since Istio 1.24 the pod annotation `sidecar.istio.io/nativeSidecar` overrides it per workload. Verify the default for your Istio version, roll it out per namespace, and remove the `/quitquitquit` wrappers and the hold-until-ready setting once it is in place.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `holdApplicationUntilProxyStarts` | Fixes start-up race with no application change | Slower pod start; if the proxy cannot become ready the whole pod hangs in start | Classic sidecars on clusters without native sidecar support |
| Longer `terminationDrainDuration` | Proxy outlives the application | Every pod termination takes at least that long; slower rollouts and node drains | Simple, predictable shutdown times |
| `EXIT_ON_ZERO_ACTIVE_CONNECTIONS` | Proxy exits as soon as it is idle, stays while it is not | Long-lived connections (gRPC streams, WebSockets) keep it alive until the grace period | Mixed workloads with variable shutdown time |
| Application retries at start-up | Robust to any dependency being late, not just the proxy | Code in every service; hides the cause | Always worth having for real dependencies; not a substitute |
| `/quitquitquit` in Jobs | Jobs complete | Wrapper in every Job; coupling to the mesh | Until native sidecars are available |
| Native sidecars | Correct ordering at start and stop, Jobs complete, init containers get network | Needs recent Kubernetes and mesh versions; sidecar resource requests now count through the whole pod life; changes failure behaviour if the sidecar cannot start | Default wherever the platform supports it |
| Sidecar-less mesh (ambient, eBPF) | No per-pod lifecycle coupling at all; proxy upgrades without pod restarts | Shared per-node component is a wider blast radius; newer operational model | New adoption, or when sidecar cost and lifecycle issues dominate (C35) |

### How the fix itself can fail

- **Hold-until-ready deadlock.** If the control plane is unreachable or the proxy's certificate cannot be issued, the proxy never becomes ready and the application never starts; the pod looks stuck rather than degraded. Guardrail: alert on pods stuck in `PodInitializing`/not ready by injected-proxy state, and keep the control plane highly available.
- **Grace period arithmetic.** With native sidecars, the sidecar's own termination happens *after* the main containers exit but still inside the same `terminationGracePeriodSeconds`. An application that uses the whole grace period leaves the proxy no time to drain and it is killed. Budget the grace period as application time plus proxy time.
- **Drain longer than the application.** A fixed 25 s drain on a service that stops in 1 s makes every rollout and node drain slower by 24 s per pod; across a 500-pod deployment that changes rollout duration materially.
- **Long-lived connections with exit-on-zero.** The proxy waits for connections that will never close and is killed at the grace period, resetting them anyway. The application must close its streams on SIGTERM (send GOAWAY).
- **Sidecar crash now restarts in place.** A native sidecar that crashes is restarted by the kubelet while the application keeps running without a proxy for that interval; traffic fails closed. Same as before, but verify probes reflect it.
- **Mixed fleets.** During migration some pods are classic and some native; runbooks and Job templates must handle both. Remove workarounds only when a namespace is fully migrated.

### Follow-ups

**1.** Three groups with different rules. Init containers run strictly one at a time in list order, each to completion, before any main container starts. Main containers (`spec.containers`) are started in list order without waiting for readiness; the only blocking step is each container's `postStart` hook. At termination, all main containers get their `preStop` hook and then SIGTERM concurrently, with no ordering at all, and SIGKILL after the grace period. Probes do not create ordering: readiness affects Service endpoints, not other containers. Native sidecars (init containers with `restartPolicy: Always`) add real guarantees: each starts in init order and must reach the started state before the next init container or the main containers start, and at termination they are stopped after the main containers, in reverse order of declaration. There is no ordering between two ordinary containers beyond that, which is why every pre-native workaround is a trick built on the `postStart` behaviour or on timers.

**2.** With native sidecars it is automatic: the proxy's startup probe gates everything after it. With classic sidecars, enable `holdApplicationUntilProxyStarts` (off by default) for the workload or mesh-wide; the injector puts the proxy first and blocks in `postStart` until it is ready. Alternatives when you cannot change mesh settings: an entrypoint wrapper that polls the proxy's readiness endpoint (`http://127.0.0.1:15021/healthz/ready`) before `exec`-ing the application, or simply making the application retry its start-up dependencies with back-off — which it should do anyway, since databases and brokers can also be late. What I would not do is add a fixed `sleep 10` to the entrypoint: it is slow when the proxy is fast and wrong when the proxy is slow. For init containers that need the network under classic sidecars, either exclude their destinations from redirection (`traffic.sidecar.istio.io/excludeOutboundIPRanges`) or move the work out of init containers; native sidecars remove that problem.

**3.** The target order is: (a) the pod is marked terminating and removed from endpoints; (b) the application keeps accepting for a few seconds while that removal propagates to all proxies and load balancers — a `preStop` sleep; (c) the application stops accepting, finishes in-flight requests and closes its outbound connections; (d) only then the proxy drains and exits; (e) everything completes inside `terminationGracePeriodSeconds`. With classic sidecars you approximate (d) by making the proxy's drain at least as long as (b) plus (c), or by exit-on-zero-connections. With native sidecars the kubelet enforces (d). In both cases the numbers must be consistent: `preStop` + application shutdown timeout + proxy drain < grace period, and the application's own graceful-shutdown timeout (for Spring Boot, `spring.lifecycle.timeout-per-shutdown-phase`) must be set, not left to chance. Verify by deleting pods under load in a test and asserting zero failed requests.

**4.** They turn the sidecar from a convention into a lifecycle type. Declared as an init container with `restartPolicy: Always` (KEP-753: alpha in v1.28, enabled by default from v1.29, stable in v1.33), a sidecar starts before the main containers and is gated by its startup probe; later init containers and the application therefore always find it ready; it is restarted independently if it crashes; it receives SIGTERM only after all main containers have exited; and it is ignored when deciding whether a pod with `restartPolicy: Never/OnFailure` has completed, so Jobs finish. Its resource requests are added to the pod's for scheduling for the whole pod lifetime (unlike ordinary init containers, which only count as a maximum). Istio, Linkerd and others support being injected this way. What they do not change: the grace period is still shared, endpoint propagation delay still needs the `preStop` pause, and the per-pod resource cost of a proxy remains.

**5.** Remove the per-pod proxy. Istio ambient mode (generally available since Istio 1.24) splits the data plane: a per-node `ztunnel` handles Layer 4 — mutual TLS, identity and TCP telemetry — for all pods on the node, and optional per-namespace or per-service-account *waypoint* proxies (ordinary Envoy deployments) handle Layer 7 policy and routing only where needed. Pods are enrolled by a namespace label and are not modified or restarted. Cilium's service mesh does Layer 3/4 in eBPF in the kernel with a per-node Envoy for Layer 7. Proxyless gRPC lets the gRPC library consume xDS configuration directly, so there is no proxy at all, at the cost of supporting only gRPC and tying features to library versions. Linkerd stays with sidecars but uses a small purpose-built Rust proxy, and can use native sidecars. The trade is the same in each case: less per-pod overhead and no lifecycle coupling, against a shared component whose failure or upgrade affects every pod on a node, and a different tenancy and debugging model (C35).

### What a weak answer misses

- The reason for "connection refused": traffic is already redirected to a port nobody listens on yet.
- That `holdApplicationUntilProxyStarts` is off by default and works through the `postStart` hook ordering.
- Shutdown arithmetic: `preStop` + application shutdown + proxy drain must fit in the grace period, including with native sidecars.
- Init containers with network calls, and Jobs, as part of the same problem.
- Native sidecars as the structural fix, with their version requirements.

Related: C19 (SIGTERM and PID 1), C25 (rollouts), C34 (mTLS migration), C35 (whether to have a mesh), S01 (slow start and probes), S03 (502s on rolling deploys), J34 (deploys drop in-flight work), N03 (new pods get no traffic), N04 (intermittent 502s).

---

## C34 — Enabling strict mTLS broke a third of traffic

### The 60-second answer

Strict mutual TLS (mTLS) tells every sidecar to reject any inbound connection that is not a mesh mTLS connection. Anything that connects in plaintext — workloads without a sidecar, a load balancer's health checker, a metrics scraper outside the mesh — is closed at the TLS handshake, which the caller sees as a connection reset. Switching it on mesh-wide in one change skipped the step that makes the migration safe: measuring who still sends plaintext. The correct sequence is permissive mode everywhere (accept both), get sidecars onto the callers that can have them, use the mesh's own telemetry (`connection_security_policy` on `istio_requests_total` and the TCP metrics, plus access logs for callers the mesh cannot name) to list the remaining plaintext sources, give each an owner and either a fix or a narrow, expiring port-level exception, then enforce namespace by namespace and finally mesh-wide. mTLS only authenticates the peer workload and encrypts; an `AuthorizationPolicy` must then say which identities may call what. And on-call needs a one-page guide to Envoy response flags, because `503 UF` and `503 UH` mean different things and neither means "the application is broken".

### Mechanism from first principles

**What the sidecar does on an inbound connection.** All inbound TCP is redirected to Envoy's inbound listener on port 15006. A listener filter inspects the first bytes: if they are a TLS ClientHello carrying the mesh's ALPN (application-layer protocol negotiation) value, the connection matches the mTLS filter chain, the handshake requires a client certificate signed by the mesh certificate authority, and the peer's identity is taken from the certificate's SPIFFE URI (`spiffe://<trust-domain>/ns/<namespace>/sa/<service-account>`). Otherwise:

```
                         PERMISSIVE                              STRICT
plaintext bytes   ->  plaintext filter chain -> app     ->  no matching chain: connection closed (client sees RST)
mesh mTLS         ->  mTLS filter chain      -> app     ->  mTLS filter chain -> app
```

`PeerAuthentication` controls this *server side* setting. Its modes are `UNSET` (inherit; treated as permissive at the root), `DISABLE`, `PERMISSIVE` and `STRICT`, and it can be scoped to the mesh (a policy named `default` in the root namespace, normally `istio-system`), a namespace, or a workload with per-port overrides.

**What the client side does.** Whether a client sidecar *originates* mTLS is a separate decision. With auto mTLS (on by default) the client sidecar sends mTLS when the destination endpoint has a sidecar and plaintext when it does not; a `DestinationRule` can override that with `tls.mode: ISTIO_MUTUAL` or `DISABLE`. So there are four combinations, and strict mode only changes the outcome of one row:

| Caller | Callee | Before (permissive) | After strict on callee |
|---|---|---|---|
| Sidecar | Sidecar | mTLS | mTLS — unaffected |
| No sidecar (legacy VM, un-injected namespace, load balancer, scraper) | Sidecar | plaintext accepted | **reset** |
| Sidecar | No sidecar | plaintext (auto mTLS detects no sidecar) | plaintext — unaffected, unless a DestinationRule forces `ISTIO_MUTUAL`, then 503 `UF` |
| No sidecar | No sidecar | plaintext, mesh not involved | unaffected |

**Why "a third".** The failures are exactly the plaintext-to-sidecar row. Worked example: 90,000 requests per second in the mesh; 60,000 are sidecar to sidecar and unaffected; 30,000 come from un-injected namespaces, legacy VMs, the load balancer's health checker and the scraper — one third, all failing at once. The health checks deserve separate attention because their failure is amplified: the load balancer marks every target unhealthy and stops sending *real* traffic to pods that would have served it (N02).

**Why kubelet probes did not fail.** The kubelet is not in the mesh either, but the injector rewrites HTTP probes (`rewriteAppHTTPProbers`) to point at the agent's port 15020, which is excluded from redirection; the agent then calls the application locally. A legacy load balancer probing the application port directly gets no such help. Similarly, Prometheus scraping the application port in plaintext fails, while scraping through the agent's merged-metrics endpoint on 15020 does not.

**What the caller sees.** The TLS-inspecting listener closes a connection for which it has no chain. A plaintext HTTP client reports "connection reset by peer" or "empty reply from server". There is no HTTP status and, importantly, no entry in the callee's HTTP access log, because the connection never reached the HTTP layer — which is why the application team sees nothing.

### Diagnosis

**During the incident.** Find plaintext sources from the destination side, where the label is reliable:

```promql
# HTTP/gRPC: who is being called in plaintext, by whom
sum by (source_workload_namespace, source_workload, destination_workload_namespace, destination_workload)
  (rate(istio_requests_total{reporter="destination", connection_security_policy!="mutual_tls"}[5m]))

# TCP services (databases, brokers) do not appear in request metrics
sum by (source_workload_namespace, source_workload, destination_workload_namespace, destination_workload)
  (rate(istio_tcp_connections_opened_total{reporter="destination", connection_security_policy!="mutual_tls"}[5m]))
```

Callers without a sidecar show `source_workload="unknown"`; to name them you need the source address from the callee's access log (`%DOWNSTREAM_REMOTE_ADDRESS%`) mapped to pod, node or load-balancer ranges. After strict mode is on, rejected plaintext produces no request metric at all, so look for the absence: a drop in `istio_requests_total` per destination at the change time, and client-side connection errors.

What policy is in force, and what a given proxy actually has:

```bash
kubectl get peerauthentication -A
kubectl get destinationrule -A -o custom-columns=NS:.metadata.namespace,NAME:.metadata.name,HOST:.spec.host,TLS:.spec.trafficPolicy.tls.mode
istioctl x describe pod $POD -n $NS            # effective mTLS mode, matching policies, routing
istioctl proxy-status                          # is every proxy SYNCED with istiod?
istioctl proxy-config secret $POD -n $NS       # workload certificate: validity, serial, trust anchor
istioctl proxy-config listeners $POD -n $NS --port 15006 -o json | grep -c transport_socket
istioctl analyze -A                            # flags policy/DestinationRule conflicts
```

Reproduce from a pod without a sidecar: `curl -v http://orders.shop.svc.cluster.local:8080/` returns `Recv failure: Connection reset by peer` under strict and `200` under permissive.

**Access logs.** Turn them on if they are off (they are off by default in most installations):

```yaml
apiVersion: telemetry.istio.io/v1
kind: Telemetry
metadata: { name: mesh-default, namespace: istio-system }
spec:
  accessLogging:
  - providers:
    - name: envoy
```

Then read the *client's* sidecar log for a failing call (`kubectl logs $CLIENT_POD -c istio-proxy`). The fields to look at are the response code, the response flags immediately after it, the response-code details and upstream transport failure reason, the upstream host and the upstream cluster. A sidecar client forced to mTLS against a plaintext server shows `503 UF` with a transport failure reason mentioning a TLS error; a server that vanished shows `503 UH` or `UF` with connection refused.

### Fix

**Immediate mitigation.** Revert enforcement, not the mesh: set the mesh-wide policy back to permissive. It takes effect in seconds and is safe, because permissive still accepts mTLS from everyone already using it.

```yaml
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata: { name: default, namespace: istio-system }   # root namespace = mesh-wide
spec:
  mtls: { mode: PERMISSIVE }
```

**Durable migration.**

1. *Inventory.* With permissive on, collect the plaintext queries above for at least a full business cycle (a month if there are month-end jobs). Output: a table of source, destination, port, volume, owner.
2. *Remove what can be removed.* Inject sidecars into remaining namespaces; move Prometheus to scrape through the agent (metrics merging) or give the scraper a sidecar or mesh certificates; point load balancers at an ingress gateway or at a health port.
3. *Record the rest as exceptions* — narrow, owned, expiring:

```yaml
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata:
  name: orders-legacy-lb-healthcheck
  namespace: shop
  annotations:
    platform.example.com/owner: team-orders
    platform.example.com/expires: "2027-03-31"
    platform.example.com/reason: "legacy LB health check on 8081; remove after gateway migration"
spec:
  selector: { matchLabels: { app: orders } }
  mtls: { mode: STRICT }
  portLevelMtls:
    8081: { mode: PERMISSIVE }      # health port only; the port is the workload's port, not the Service's
```

A CI check or policy controller fails the build when `expires` is in the past.

4. *Enforce incrementally.* One namespace at a time, least critical first, watching error rates and the plaintext metric (which must already be zero for that namespace apart from recorded exceptions):

```yaml
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata: { name: default, namespace: shop }
spec:
  mtls: { mode: STRICT }
```

5. *Mesh-wide strict* in the root namespace once every namespace is strict, so new namespaces are strict by default.
6. *Authorisation.* Default-deny per namespace, then explicit allows by identity:

```yaml
apiVersion: security.istio.io/v1
kind: AuthorizationPolicy
metadata: { name: allow-nothing, namespace: shop }
spec: {}                                   # no rules: denies everything in the namespace
---
apiVersion: security.istio.io/v1
kind: AuthorizationPolicy
metadata: { name: orders-callers, namespace: shop }
spec:
  selector: { matchLabels: { app: orders } }
  action: ALLOW
  rules:
  - from:
    - source:
        principals: ["cluster.local/ns/shop/sa/checkout", "cluster.local/ns/ops/sa/backoffice"]
    to:
    - operation: { methods: ["GET", "POST"], paths: ["/v1/orders", "/v1/orders/*"] }
```

Roll authorisation out the same way: Istio supports a dry-run annotation on policies (`istio.io/dry-run: "true"`; verify its maturity for your version) so that denials are logged and counted before they are enforced.

7. *On-call training.* A runbook page with the response-flag table from follow-up 5, the three `istioctl` commands above, and a practised drill.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Permissive indefinitely | Nothing breaks | No guarantee: any workload can still be called in plaintext, so encryption and identity are optional | Only as a migration stage with an end date |
| Strict per namespace, staged | Small blast radius, quick rollback per namespace | Weeks of elapsed time; policy sprawl during migration | The default approach |
| Mesh-wide strict in one change | Fast | The incident in the scenario | Only on a new mesh with no legacy callers |
| Port-level exceptions | Unblocks legacy health checks and scrapers | Plaintext holes; must be tracked and expired | Callers that cannot join the mesh yet |
| Route external callers through a gateway | Legacy callers terminate at one controlled point; mesh behind is strict | Extra hop; gateway capacity and configuration | Load balancers, VMs, partners |
| `AuthorizationPolicy` by identity | Least privilege between services | Policy maintenance; a wrong policy is an outage (403) | After strict mTLS, staged with dry-run |

### How the fix itself can fail

- **Observation window too short.** A quarterly batch job calling in plaintext was not in the two-week inventory. Guardrail: a long window, plus a quick rollback path per namespace, plus alerts on client-side resets after each enforcement step.
- **Exceptions that never expire.** Guardrail: owner and expiry metadata enforced in CI, and a dashboard of open exceptions.
- **Policy precedence surprises.** Workload-level policy overrides namespace, which overrides mesh; a forgotten workload-level `PERMISSIVE` silently weakens a strict namespace, and a stray `DestinationRule` with `tls.mode: DISABLE` makes a client send plaintext to a strict server. Guardrail: `istioctl analyze` in CI and a periodic audit of all `PeerAuthentication` and `DestinationRule` TLS settings.
- **Authorisation without identity.** An `ALLOW` policy on `principals` denies any plaintext caller, because it has no principal. Applying authorisation before strict mTLS breaks the same legacy callers again, with `403` and `RBAC: access denied` this time.
- **Certificate issuance outage.** With strict mode, an expired workload certificate is a hard failure. If the control plane is unavailable for longer than the certificate lifetime, proxies cannot renew (C31). Guardrail: highly available control plane, alert on certificate remaining lifetime, and a root/intermediate rotation runbook (N19).
- **Server-first protocols.** Protocols where the server speaks first (MySQL, SMTP) cannot be sniffed in permissive mode and need explicit configuration; test them separately.

### Follow-ups

**1.** They are settings of the *receiving* sidecar. Permissive accepts both plaintext and mesh mTLS on the same port by inspecting the first bytes of each connection; it exists so that a service can gain a sidecar before all of its callers have one. Strict accepts only mTLS with a valid client certificate from the mesh's trust domain and closes everything else. `DISABLE` turns mTLS off for the workload, and `UNSET` inherits from the parent scope. Scope resolution is workload over namespace over mesh, with optional per-port overrides on workload-scoped policies. Neither mode controls what a client sends: that is auto mTLS, or a `DestinationRule` TLS mode. In permissive mode a mesh client still uses mTLS to a mesh server, so most traffic is already encrypted; what permissive cannot give you is a guarantee, since an attacker or a misconfigured client can still connect in plaintext.

**2.** Use the destination-side telemetry. `istio_requests_total{reporter="destination"}` carries `connection_security_policy` with values `mutual_tls` or `none`; anything not `mutual_tls` is a plaintext caller, grouped by source and destination workload. Repeat with `istio_tcp_connections_opened_total` for non-HTTP ports. For sources the mesh cannot identify (`unknown`), enable access logs on the destinations and map source addresses to load-balancer subnets, node addresses, VM ranges and un-injected pods. Cross-check with a list of pods lacking the proxy container and namespaces lacking the injection label. Run the collection through at least one full cycle of scheduled work. The result is a finite list; each row gets an owner and a disposition (inject, re-route, exception with expiry). Enforcement of a namespace is allowed when its row count is zero apart from recorded exceptions.

**3.** mTLS proves two things: the bytes are encrypted and integrity-protected in transit, and each side holds a private key for a certificate issued by the mesh authority to a specific workload identity — in Kubernetes, a service account in a namespace. It does not prove that this identity *should* be calling this endpoint, and it says nothing about the end user on whose behalf the call is made. Without authorisation, strict mTLS means "any workload in the mesh can call any other, encrypted". Authorisation policy adds: which principals or namespaces may reach which workload, on which methods and paths (`ALLOW`), explicit denials that take precedence (`DENY`), delegation to an external authoriser (`CUSTOM`), and — together with `RequestAuthentication` — validation of end-user JSON Web Tokens and rules on their claims. The practical end state is default-deny per namespace with explicit allows, and user-level checks still performed by the application or a gateway (S26–S28).

**4.** Each sidecar's agent generates a private key locally and sends a certificate signing request to the control plane's certificate authority (istiod), authenticating with the pod's projected Kubernetes service-account token. Istiod validates the token with the Kubernetes API, and signs an X.509 certificate whose subject alternative name is the SPIFFE identity derived from namespace and service account. The agent hands key and certificate to Envoy over the secret discovery service, in memory — the key never leaves the pod and is never written to a Secret. Workload certificates are short-lived (24 hours by default) and the agent requests a new one well before expiry, with Envoy picking it up without restart. The signing certificate is either a self-signed root generated by istiod (long-lived, and rotating it is a planned operation) or, better for multi-cluster and governance, an intermediate certificate issued from your own PKI and plugged in. Failure modes to monitor: istiod unavailable beyond certificate lifetime, clock skew, expiry of the root or intermediate, and trust-domain mismatch between clusters.

**5.** Read the client-side proxy log first, because the client's proxy made the decision. After the status code comes the response-flags field; `-` means the proxy had nothing to add and the response came from the application.

| Flag | Meaning | Usual cause |
|---|---|---|
| `UF` | Upstream connection failure | Connection refused, or TLS handshake failure — mTLS mismatch, expired certificate |
| `UH` | No healthy upstream | No endpoints, or all ejected by outlier detection |
| `UO` | Upstream overflow | Circuit breaking: connection pool or pending-request limits in a `DestinationRule` |
| `NR` | No route found | No matching route or filter chain; missing or wrong `VirtualService`/`ServiceEntry` |
| `URX` | Upstream retry limit exceeded | Retries exhausted, all attempts failed |
| `UT` | Upstream request timeout | Route timeout shorter than the upstream's response time |
| `UC` | Upstream connection termination | Upstream closed mid-request: pod shutting down, idle-timeout race (N04) |
| `DC` | Downstream connection termination | The caller went away before the response |

Alongside the flag, the response-code details and upstream transport failure reason give the specifics (for example a TLS alert text), the upstream host says which pod was tried, and comparing the client-side and server-side logs for the same request ID tells you which hop failed: an entry on the client side and none on the server side means the request never arrived. An `RBAC: access denied` body with `403` is an authorisation policy, not mTLS.

### What a weak answer misses

- Server-side mode (`PeerAuthentication`) and client-side origination (auto mTLS, `DestinationRule`) are separate settings; strict only breaks plaintext callers of sidecar workloads.
- Measuring plaintext from telemetry before enforcing, including TCP metrics and unnamed sources.
- Rejected plaintext leaves no HTTP access-log entry on the server.
- mTLS is authentication of workloads, not authorisation and not user identity.
- Exceptions need owners and expiry; rollback is to permissive, not to no mesh.

Related: C33 (sidecar lifecycle), C35 (mesh cost and failure modes), C30 (network policy and tenancy), C31 (control-plane dependence), N02 (all backends unhealthy), N04 (intermittent 502s), N19 (certificate expiry), S26 (token propagation), S27 (trusting the network).

---

## C35 — Do we need a service mesh at all?

### The 60-second answer

Start from the requirement, not the product. A mesh earns its cost when you need something that libraries cannot deliver uniformly: workload identity and encryption between every pair of services regardless of language, policy enforced outside application code, and traffic shifting that is independent of deployment. If the driver is "mTLS everywhere" for a compliance or zero-trust requirement, that is a real reason. If the driver is retries and timeouts, the applications already have them, and the nine-attempts test shows that adding a second retry layer makes things worse. The proposal's cost is concrete: 3,000 × 0.2 vCPU = 600 vCPU and 3,000 × 150 MB = 450 GB of memory, a few milliseconds on every hop multiplied by call depth, a control plane that becomes a tier-0 dependency, and a team to run it. My evaluation: do not adopt a full sidecar mesh for resilience features; if identity and encryption are required, prefer a sidecar-less Layer 4 data plane or a scoped rollout to the namespaces that need it, assign every resilience concern to exactly one layer, and stage adoption with exit criteria.

### Mechanism from first principles

**Where the overhead comes from.** A sidecar mesh puts a full Layer 7 proxy next to every application container and redirects all its traffic through it.

```
Without mesh:   app A ---------------------------------------------> app B        1 TCP connection, 0 proxies

With sidecars:  app A -> [proxy A] ======== mTLS ========> [proxy B] -> app B    3 connections, 2 proxies
                          parse HTTP, route,                 terminate TLS,
                          load-balance, retry,               authorise, parse,
                          originate TLS, telemetry           telemetry
```

Each hop adds two user-space proxy traversals: four extra passes through the kernel's network stack, two HTTP parses, a TLS record encryption and decryption, and telemetry generation. That is the "few milliseconds" at p99. It compounds with depth: a request that passes through 6 services makes 5 hops; at 2.5 ms per hop that is 12.5 ms added to p99 before any tail amplification.

Memory comes from configuration. By default every sidecar receives the configuration for every service in the mesh — listeners, clusters, endpoints — so per-proxy memory grows with mesh size, and a change to one service is pushed to every proxy. 150 MB per proxy is a mesh that has not been scoped. Scoping each proxy to its real dependencies (Istio's `Sidecar` resource) cuts memory and push volume substantially but is dependency data someone must maintain.

**The cost at this scale.**

- CPU: 600 vCPU. On 16-vCPU nodes that is 37.5, so 38 nodes of pure proxy if those are requests the scheduler must honour.
- Memory: 450 GB; on 64 GB nodes about 7 nodes' worth — CPU is the binding dimension.
- Money, with a stated assumption of $0.04 per vCPU-hour blended: 600 × 0.04 × 730 h ≈ $17,500 a month, about $210,000 a year, before memory, cross-zone telemetry traffic and metrics storage (a mesh multiplies metric cardinality: every source–destination pair times response code).
- People: a control plane with a quarterly release cadence, proxy upgrades that require restarting all 3,000 pods, certificate authority management and policy review. Realistically two to three engineers' continuing attention.

**Why nine attempts.** Retries multiply across layers (N26). The client library makes 3 attempts. Each of those is an HTTP request through the sidecar, whose policy is 1 try plus 2 retries, so 3 attempts each: 3 × 3 = 9 requests arrive at a struggling upstream for one user request. If the callee itself calls another service with the same two layers, the bottom service sees 9 × 9 = 81. This is how a mesh added "for resilience" converts a partial failure into an overload. Istio's default HTTP retry policy is 2 retries on `connect-failure,refused-stream,unavailable,cancelled` (the mesh-config reference also lists `retriable-status-codes`); since Istio 1.24 the default no longer retries on HTTP 503 because that is unsafe for non-idempotent requests. Verify what your version does by default — the point is that there *is* a default, and it is on unless you turn it off.

Timeouts conflict in the same way. If the application's total deadline is 2 s with 3 attempts of 600 ms, and the mesh route has a 1 s timeout with its own retries, the mesh cuts off the application's second attempt mid-flight and returns `504 UT`; the application counts a failure it did not cause and retries again.

### Diagnosis

Evidence to gather before deciding:

1. **The requirement, in writing.** Which control is being asked for — encryption in transit between services, workload authentication, least-privilege authorisation, uniform telemetry, progressive delivery? Who is asking (an auditor, a security standard, a customer contract)? What exactly would satisfy it?
2. **Language and framework spread.** If 95% of services are JVM services on one shared library, libraries can deliver consistency. If there are six languages and vendor software, they cannot.
3. **What already exists.** Inventory current retry, timeout and circuit-breaker settings per client; current TLS coverage; how traffic shifting is done today (C25).
4. **Measured overhead on your workload.** Run a representative service pair with and without sidecars at production request sizes; compare p50/p99 latency and CPU per 1,000 requests. Proxy overhead depends heavily on request rate, payload size and telemetry settings; do not rely on the estimate.

```bash
kubectl top pods -A --containers | awk '$3=="istio-proxy"{cpu+=$4; mem+=$5} END{print cpu "m", mem "Mi"}'
istioctl proxy-config clusters $POD -n $NS | wc -l      # how much config each proxy carries
istioctl proxy-status | grep -vc SYNCED                 # proxies behind the control plane
```

```promql
# Attempt amplification: upstream requests seen by the callee per request sent by the caller application
sum(rate(istio_requests_total{reporter="destination", destination_workload="inventory"}[5m]))
  / sum(rate(http_client_requests_seconds_count{service="checkout", uri=~"/inventory.*"}[5m]))
```

A ratio near 1 in normal operation and above it during a brown-out shows where retries stack. In the test from the scenario it reached 9.

5. **Operational readiness.** Who would be on call for the control plane? What is the upgrade procedure? How is a bad mesh configuration prevented from reaching every proxy (N10)?

### Fix

**Recommended design.**

1. *Decide by requirement.* If workload identity and encryption are required: adopt a mesh for that purpose only, starting at Layer 4. If they are not required: do not adopt; improve the shared client library and use the ingress layer for traffic shifting.
2. *Prefer the cheapest data plane that meets the requirement.* For Layer 4 identity and encryption, a sidecar-less mode (Istio ambient: enrol a namespace by label, no pod restarts) avoids 3,000 proxies:

```bash
kubectl label namespace shop istio.io/dataplane-mode=ambient
# Layer 7 policy only where needed: a waypoint proxy for one namespace
istioctl waypoint apply -n shop --enroll-namespace
```

3. *One layer owns each resilience concern.* Write it down as policy:

| Concern | Owner | Reason |
|---|---|---|
| Retries | Application library | Only the application knows whether an operation is idempotent and has a retry budget |
| Per-attempt and total timeouts, deadlines | Application, propagated in headers | Deadline must shrink along the call chain (N27) |
| Circuit breaking, bulkheads, fallbacks | Application | Needs per-operation semantics and a fallback |
| Connection-level failure (connect refused, reset before request) | Mesh, at most 1 retry, or none | Safe at this level; nothing was sent |
| Outlier ejection of bad endpoints | Mesh or load balancer | Needs a fleet-wide view of endpoints |
| Encryption, identity, coarse authorisation | Mesh | Uniform across languages |
| Traffic shifting, mirroring | Mesh or gateway | Independent of application code |

4. *Turn mesh retries off (or down to connection-level only) and make mesh timeouts looser than application deadlines.* Mesh-wide default, then per route where needed:

```yaml
# IstioOperator / Helm values: meshConfig
meshConfig:
  defaultHttpRetryPolicy:
    attempts: 0
---
apiVersion: networking.istio.io/v1
kind: VirtualService
metadata: { name: inventory, namespace: shop }
spec:
  hosts: ["inventory.shop.svc.cluster.local"]
  http:
  - route:
    - destination: { host: inventory.shop.svc.cluster.local }
    retries:
      attempts: 1
      retryOn: connect-failure,refused-stream     # nothing reached the application
    # no "timeout" here: the application owns the deadline
```

5. *If sidecars are used, scope them.*

```yaml
apiVersion: networking.istio.io/v1
kind: Sidecar
metadata: { name: default, namespace: shop }
spec:
  egress:
  - hosts:
    - "./*"                        # services in this namespace
    - "istio-system/*"
    - "payments/*"                 # declared dependencies only
```

6. *Stage it.* Pilot on two or three namespaces with different profiles (a chatty internal API, a latency-critical path, a batch workload) for a quarter. Exit criteria agreed in advance: p99 overhead under an agreed number of milliseconds per hop, resource overhead within budget, zero incidents attributable to the mesh, a completed control-plane upgrade, on-call able to diagnose a mesh fault unaided (C34). If the criteria are missed, the mesh is removed from the pilot namespaces — which must be tested as part of the pilot.

**What I would not do.** Inject sidecars into 3,000 pods in one programme; enable mesh retries and timeouts on top of existing ones "for defence in depth"; adopt the mesh for dashboards alone (OpenTelemetry instrumentation is cheaper); or make the mesh a prerequisite for unrelated work.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Full sidecar mesh | Layer 7 everything, per-pod isolation of proxy failures, mature | 600 vCPU / 450 GB here; latency per hop; lifecycle issues (C33); restarts for upgrades | Polyglot estate needing Layer 7 policy broadly, with a platform team |
| Sidecar-less Layer 4 (ambient ztunnel), waypoints where needed | Identity and encryption at a fraction of the resources; no pod changes | Shared per-node component; newer; Layer 7 features only via waypoints | mTLS is the requirement; Layer 7 needed for a minority |
| eBPF data plane with transparent encryption (Cilium, WireGuard or IPsec) | Encryption in the kernel, network policy, low overhead | Node-level rather than workload-certificate identity for the encryption itself; ties you to the CNI | Encryption in transit is the requirement and the CNI is already Cilium |
| Shared client libraries only | No extra hop, application-aware resilience | Per-language effort; version drift across teams; no enforcement | One or two languages, strong platform library ownership |
| Proxyless gRPC (xDS in the client) | Mesh traffic management without proxies | gRPC only; features depend on library version | gRPC-dominant estates |
| Gateway-only traffic management | Canary and shifting at the edge, nothing per pod | Nothing for service-to-service calls | Traffic shifting is the only need |
| Do nothing new | No cost | Requirement unmet if identity or encryption is mandated | When no requirement exists |

### How the fix itself can fail

- **"One layer owns retries" erodes.** A team adds a `VirtualService` retry to fix an incident. Guardrail: admission policy that rejects `retries.attempts` above 1 or `retryOn` values beyond connection-level, and the amplification ratio on a dashboard with an alert.
- **Ambient's shared component.** A ztunnel fault or upgrade affects every pod on the node. Guardrail: node-by-node rollout with health gates, and disruption-aware upgrade as for any DaemonSet on the data path.
- **Sidecar scoping goes stale.** A new dependency not listed in the `Sidecar` egress produces `NR` or blackholed calls. Guardrail: generate the scope from declared dependencies in the service manifest, test in staging, and make the failure mode obvious in the runbook.
- **Pilot that cannot be exited.** Policies and dashboards accumulate until removal is impractical. Guardrail: rehearse removal in the pilot; keep applications ignorant of the mesh (no mesh-specific headers or assumptions).
- **Library-only path stalls.** Without a mesh, encryption depends on every team upgrading a library. Guardrail: if the requirement is mandatory and time-bound, that is itself the argument for the Layer 4 mesh.

### Follow-ups

**1.** A mesh gives uniformity and separation: every workload gets a cryptographic identity and encrypted transport without code or per-language libraries; policy (who may call whom) is enforced outside the application and can be audited centrally; telemetry for every hop has the same shape in every language; traffic can be shifted, mirrored or fault-injected by configuration; and upgrading the behaviour does not require 3,000 application releases. Libraries give semantics and efficiency: the application knows whether an operation is idempotent, what a sensible fallback is, how much deadline remains, which errors are worth retrying and which bulkhead a call belongs to; there is no extra hop or proxy to run; failures are visible in-process with full context; and behaviour is testable in unit tests. A proxy sees bytes and status codes, not intent — it cannot know that `POST /payments` must not be retried without an idempotency key (S36, N29). So the mesh is good at identity, encryption, coarse policy and endpoint health, and the library is good at request-level resilience.

**2.** Assign each concern to one layer and configure the other layer to stay out of the way. Retries belong in the application, with a retry budget (for example at most 10% extra load) and back-off with jitter; the mesh retries nothing, or only connection-level failures where no bytes reached the upstream, at most once. Total attempts are then the application's number, not a product. For timeouts, the application owns a deadline that is propagated and reduced at each hop; mesh route timeouts are either unset or set clearly above the application's total budget so they act only as a backstop for a misbehaving client. Circuit breaking: use the mesh's outlier detection for ejecting bad endpoints, the library's breaker for failing fast per operation, and make sure mesh connection-pool limits are not so tight that they reject normal bursts with `UO`. Enforce by policy and verify by measurement: the ratio of upstream requests received to requests originated should stay near 1 under fault injection. See N26 and S34 for ordering within the application.

**3.** Resources: 600 vCPU and 450 GB as requests, roughly 38 additional 16-vCPU nodes, on the order of $200,000 a year at ordinary cloud prices, though real usage depends on request rate and the figure should be re-measured — idle proxies use far less than their requests, so the cost is mostly reserved capacity unless requests are tuned. Latency: two proxies per hop, a few milliseconds at p99 per hop, multiplied by call depth and worsened when proxies are CPU-throttled (C23). Scaling behaviour: pod start time increases; HPA calculations on CPU now include a proxy container; node density drops. Telemetry: metric series multiply with source–destination pairs and can become the largest tenant of the metrics system. Operations: a control plane to upgrade several times a year, proxy version skew, certificate authority operations, policy review, on-call training and incident load. Opportunity cost: the platform team's next year. A sidecar-less Layer 4 mode changes the resource line by an order of magnitude (per node rather than per pod) but not the operational line.

**4.** Several, and they are correlated across the fleet, which is what makes them dangerous. A bad configuration push — a wrong `VirtualService`, `DestinationRule` or authorisation policy — takes effect on every proxy within seconds (N10). A control-plane outage leaves existing proxies running on their last configuration but stops new endpoints being learned, and if the injection webhook fails closed, new pods cannot be created at all, including during an unrelated scale-out. Certificate problems: an expired root or intermediate, or a control plane down for longer than the workload certificate lifetime, breaks all mTLS at once (C34). Lifecycle races at pod start and stop, and Jobs that do not complete (C33). Proxy resource exhaustion: a sidecar that is out-of-memory killed or CPU-throttled fails the pod's traffic while the application looks healthy. Default connection-pool and retry settings that interact badly with applications. Protocol detection errors and server-first protocols. Proxy upgrades needing a rolling restart of everything. And debugging gets harder: every network symptom now has three more places to look.

**5.** In rough order of weight. For encryption only: the CNI's transparent encryption (WireGuard or IPsec between nodes) plus network policies. For identity and encryption without sidecars: ambient mode's Layer 4 tunnel, or SPIFFE/SPIRE issuing certificates that applications or libraries use directly. For gRPC estates: proxyless gRPC with xDS. For a lighter sidecar: Linkerd's small Rust proxy, with fewer features and lower overhead. For traffic shifting only: an ingress or Gateway API implementation with a progressive-delivery controller at the edge (C25). For resilience: a maintained shared client library per language with sensible defaults, plus load-balancer or gateway outlier detection. For telemetry: OpenTelemetry auto-instrumentation. Each is a partial answer; the skill is matching the smallest one to the actual requirement and being explicit about what is not covered.

### What a weak answer misses

- Starting from features rather than the requirement that only a mesh can meet.
- The retry multiplication (3 × 3 = 9, 81 one level down) and the rule that each concern has exactly one owner.
- Doing the arithmetic: 600 vCPU, 450 GB, per-hop latency times call depth, plus people.
- Correlated failure modes: configuration push, injection webhook, certificates.
- Sidecar-less and library options, and a pilot with exit criteria that includes removal.

Related: C33 (sidecar lifecycle), C34 (mTLS migration and proxy diagnostics), C23 (CPU throttling), C25 (progressive delivery), N10 (a routing change broke everything), N21–N27 (resilience layers, retries, deadlines), S34 (ordering of retry, breaker, time limiter), S36 (idempotency keys).

---

## C36 — `OrderShipped` arrived before `OrderCreated`

### The 60-second answer

A partitioned log orders records only within one partition. With a random key, the events of one order are scattered over 12 partitions, and the consumer reads those partitions independently, so the order in which it sees `OrderCreated` and `OrderShipped` depends on which partition happens to be further behind. The retry topic made it worse because it is, by design, a second path with a delay: a failed event is parked while later events for the same order carry on. The fix has three layers. Producer: key every event by the aggregate ID (`orderId`) so one order lives in one partition, with idempotence on so retries cannot reorder, and derive the event sequence from the database transaction that changed the order, not from the time `send()` was called. Consumer: carry a per-aggregate version in every event and apply it conditionally, so a stale or duplicate event is a no-op and a gap is detected rather than applied blindly. Operations: treat the partition count as fixed for keyed topics, and retry without leaving the partition (blocking retries for transient faults, then park the whole key). Ordering is scoped to the aggregate; global ordering is almost never needed and costs all parallelism.

### Mechanism from first principles

**What the log guarantees.** A topic is a set of independent append-only logs. Within a partition, each record gets a monotonically increasing offset and a consumer reads in offset order. Between partitions there is no relation at all: no shared clock, no shared offset.

```
random key, 12 partitions                         key = orderId
P3:  ... [OrderShipped  o-42]  <- consumer here   P7: [OrderCreated o-42][AddressChanged v2][AddressChanged v3][OrderShipped o-42]
P9:  ... lagging ... [OrderCreated o-42]              one partition, one reader thread, offset order = business order
P1:  [AddressChanged o-42 v3]
P11: ... lagging ... [AddressChanged o-42 v2]
```

**How likely is it?** With a uniformly random key, two events of the same order land in the same partition with probability 1/12 ≈ 8.3%; 91.7% of pairs are on different partitions. A pair on different partitions is seen out of order when the difference in consumer lag between the two partitions exceeds the time between the two events. `OrderCreated` and `OrderShipped` are hours apart, so that pair is only inverted when a partition is hours behind — after a consumer outage, a rebalance storm (S35) or a replay. Two `AddressChanged` events three seconds apart are inverted whenever two partitions' lags differ by more than three seconds, which is ordinary. That is exactly the "occasionally" in the scenario, and why the address case is the more frequent one.

**Keys and the partitioner.** For a record with a key, the Java client's default partitioner computes a murmur2 hash of the serialised key modulo the number of partitions. Same key, same partition — as long as the partition count does not change. Going from 12 to 24 partitions changes the mapping for about half the keys: order `o-42`'s old events are in partition 7, its new ones in partition 19, and the consumer of partition 19 may be ahead of the remaining backlog in 7. Records with a null key are spread (sticky per batch), with no per-entity ordering.

**Producer retries.** A producer sends batches per partition and may have several in flight. Without idempotence, if batch 1 fails transiently and batch 2 succeeds, the retry of batch 1 is appended after batch 2: reordering inside one partition. With `enable.idempotence=true` (the default since Kafka 3.0) each batch carries a producer ID and sequence number, and the broker rejects out-of-sequence appends, so order is preserved with up to 5 in-flight requests per connection, and retries do not create duplicates in the log.

**Ordering before the producer.** The log can only preserve the order in which records were *sent*. If two application instances update the same order and each publishes after its own commit, the sends can race: the instance that committed second can publish first. The log then faithfully stores the wrong order. The business order is defined by the database — the row version incremented under a lock or optimistic check — so the version must be assigned in the transaction and travel in the event (and publication should go through an outbox, D27).

**Consumer-side reordering.** Three ways to lose order after the log got it right:

- *Retry topics.* A failed record is forwarded to `orders.retry-1` and the consumer commits and moves on. Later records for the same key are processed while the failed one waits out its delay.
- *Parallel processing.* Handing polled records to a thread pool lets two records of the same key run concurrently; completion order is arbitrary.
- *Redelivery.* After a crash or rebalance, the new owner restarts from the last committed offset and re-applies records that were already applied. If the view has since moved on (through another path, or because the commit lagged), an old value overwrites a new one. Duplicates are a special case of stale events.

### Diagnosis

1. **Confirm the scatter.** Dump the events for one affected order with partition and offset:

```bash
kafka-console-consumer --bootstrap-server $BS --topic orders --from-beginning \
  --property print.key=true --property print.partition=true \
  --property print.offset=true --property print.timestamp=true \
  | grep '"orderId":"o-42"'
```

The hypothesis is right when the same `orderId` appears under several partitions and the keys look like random UUIDs. After the fix, one order shows one partition and ascending offsets.

2. **Topic and lag.**

```bash
kafka-topics --bootstrap-server $BS --describe --topic orders          # PartitionCount: 12 — and has it ever changed?
kafka-consumer-groups --bootstrap-server $BS --describe --group order-view   # LAG per partition; uneven lag = inversion window
```

3. **Producer settings.** The client logs its effective configuration at start (`ProducerConfig values:`). Check `enable.idempotence`, `acks`, `max.in.flight.requests.per.connection`, `retries`, and whether a custom `partitioner.class` is set. Explicitly setting `acks=1` or `acks=0`, or `max.in.flight` above 5, disables or conflicts with idempotence.

4. **Consumer topology.** Is there a retry-topic chain (`@RetryableTopic`, or hand-rolled `*.retry-*` topics)? Does the listener hand off to an executor? Is `concurrency` implemented as one thread per partition (safe) or as a worker pool behind one poller (unsafe)?

5. **Measure it permanently.** Have the consumer count events by outcome — `applied`, `duplicate`, `stale`, `gap` — per event type. Before the fix `stale` is non-zero on every busy day; after keying it should fall to near zero, with spikes only after redeliveries. A sustained `gap` count means events are missing or the producer's versions are wrong.

### Fix

**Immediate mitigation.** Make the consumer version-aware first (it is safe with any producer behaviour and stops the visible damage), and take the order-view consumer off the non-blocking retry topic. Then change the producer's key.

**Producer.**

```properties
# producer.properties
acks=all
enable.idempotence=true
max.in.flight.requests.per.connection=5
retries=2147483647
delivery.timeout.ms=120000
```

```java
// The version comes from the order row, incremented in the same transaction that produced the change.
ProducerRecord<String, OrderEvent> record =
    new ProducerRecord<>("orders", event.orderId(), event);          // key = aggregate id
record.headers().add("event-id", event.eventId().toString().getBytes(UTF_8));
producer.send(record, (meta, ex) -> { if (ex != null) failures.increment(); });
```

Every event carries `orderId`, `version` (1, 2, 3 … per order, no gaps) and `eventId`. Changing the key of an existing topic is itself an ordering hazard — old events are in old partitions — so switch at a quiet moment or publish keyed events to a new topic and move consumers once the old one is drained.

**Consumer: conditional apply.** For a view that is last-writer-wins per order, one statement handles duplicates and stale events:

```sql
INSERT INTO order_view (order_id, status, shipping_address, version, updated_at)
VALUES (:orderId, :status, :address, :version, now())
ON CONFLICT (order_id) DO UPDATE
   SET status = EXCLUDED.status,
       shipping_address = EXCLUDED.shipping_address,
       version = EXCLUDED.version,
       updated_at = now()
 WHERE order_view.version < EXCLUDED.version;      -- 0 rows updated => stale or duplicate: ignore
```

That works when each event carries the full state it is asserting (event-carried state). When events are deltas that must be applied in sequence, require the exact next version and park anything that arrives early:

```java
@Transactional
public void on(OrderEvent e) {
    long current = view.currentVersion(e.orderId()).orElse(0L);
    if (e.version() <= current) { metrics.count("stale"); return; }          // duplicate or old
    if (e.version() > current + 1) {                                         // gap: something is still on its way
        parked.save(e.orderId(), e.version(), e);                            // unique (order_id, version)
        metrics.count("gap"); return;
    }
    view.apply(e);                                                           // sets version = e.version()
    for (OrderEvent next : parked.drainContiguous(e.orderId(), e.version() + 1)) view.apply(next);
}
```

A sweeper alerts on parked events older than a threshold; a gap that never closes is a lost event and needs repair from the source, not silence.

**Retries without reordering.** For an order-sensitive consumer: retry in place with bounded back-off for transient faults (the partition waits, order holds); for a record that still fails, send it to a dead-letter topic *and* mark its key as blocked so later events for that key are parked behind it rather than applied. Non-blocking retry topics stay for order-insensitive consumers (the same rule as the existing saga sheet). In Spring Kafka terms:

```java
@Bean
DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template);            // -> orders.DLT, same partition number
    var backOff = new ExponentialBackOffWithMaxRetries(5);                  // blocking, in order
    backOff.setInitialInterval(200); backOff.setMultiplier(2.0); backOff.setMaxInterval(5_000);
    return new DefaultErrorHandler(recoverer, backOff);
}
```

Keep total blocking time below `max.poll.interval.ms`, or the retry causes a rebalance (S35).

**Parallelism with order.** Scale by partitions (one thread per partition), or use a key-ordered executor: hash the key to one of N single-threaded workers and commit only offsets below the lowest unfinished record.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Key by aggregate ID | Per-order ordering, full parallelism across orders | Hot keys skew partitions; partition count becomes hard to change | Default for entity events |
| Version-checked consumer | Correct under duplicates, redelivery, replays, key changes | A version column and discipline in every producer | Always; it is the only defence that does not depend on the transport |
| Park-on-gap (strict sequence) | Deltas applied exactly in order | State for parked events; a lost event blocks the aggregate until repaired | Delta events, state machines |
| Full-state events, last-writer-wins | Simplest consumer; gaps do not matter | Larger events; intermediate states can be skipped | Views and caches |
| Blocking retry | Order preserved | One bad record delays its partition | Order-sensitive consumers, transient faults |
| Non-blocking retry topics | Partition keeps flowing | Reorders by design | Order-insensitive side effects only |
| Single partition | Total order | One consumer thread; throughput ceiling; no parallelism | Low-volume topics that truly need it |

### How the fix itself can fail

- **Hot key.** One merchant's account as key puts 30% of traffic on one partition. Guardrail: key by the smallest aggregate that needs ordering (order, not merchant); monitor per-partition throughput.
- **Versions that are not gap-free.** A producer that increments the version on rollback-prone paths, or publishes only some changes, makes strict-sequence consumers park forever. Guardrail: version assigned in the committing transaction and published via outbox; `gap` metric and parked-age alert.
- **Blocked partition.** Blocking retries on a permanently failing record stall everything behind it. Guardrail: bounded attempts, then dead-letter plus per-key parking; alert on consumer lag.
- **Dead-letter replays out of order.** Re-injecting a dead-lettered event later is another stale event; the version check makes it harmless, which is the reason to have it.
- **Adding partitions later.** Someone raises the count for throughput and silently breaks per-key order for in-flight aggregates. Guardrail: document keyed topics as fixed-partition; over-provision at creation; change only via a new topic and a drained cut-over.
- **Idempotence is per producer session.** A producer that restarts and re-sends from application state (not via an outbox) gets a new producer ID; duplicates and reordering relative to the earlier session are possible. The consumer's version check covers it.

### Follow-ups

**1.** Total order within a partition, by offset, as appended by the partition leader; a consumer in a group reads each assigned partition in offset order, and each partition is owned by one consumer in the group at a time. Nothing across partitions, and nothing about the relation between a record's timestamp and its offset. Delivery is at-least-once by default: after a failure, a suffix of a partition can be re-read, in order, from the last committed offset — so "in order" includes "possibly again". Kinesis shards and SQS FIFO message groups (C03) give the same shape of guarantee: order per shard or group, parallelism across them. The design consequence is that the unit of ordering must be chosen and mapped to the partitioning key: one aggregate, one key.

**2.** The key selects the partition, so it defines the ordering scope: a random key gives none, the aggregate ID gives per-aggregate order, a coarse key (tenant) gives more order than needed and worse balance. Partition count is part of the hash function: increasing it remaps keys, so events for the same aggregate before and after the change are in different partitions and can be consumed out of order; Kafka does not move existing data. Plan the count up front for peak throughput and consumer parallelism with headroom, and treat growth as a migration to a new topic. Producer retries: with idempotence, sequence numbers per partition make retries safe for order with up to five in-flight requests; without it, retries with more than one in-flight request can reorder, and the old remedy was `max.in.flight.requests.per.connection=1` at a throughput cost. Idempotence does not help when the application itself calls `send()` in the wrong order, sends from several threads or instances for the same aggregate without a common sequence, or re-sends after a delivery timeout.

**3.** A retry topic moves a failed record to another topic to be consumed after a delay, and the main consumer continues. Any later record for the same key overtakes it: `AddressChanged v2` fails and goes to retry, `v3` is applied, then `v2` arrives from the retry topic and — without a version check — overwrites `v3`. Each further retry tier lengthens the window. Parallel consumers break order when the unit of parallelism is not the key: a worker pool behind a poller runs two records of one order at once; committing offsets out of order can also skip or repeat work. Safe parallelism is partition-level (one thread per partition) or key-level (records of one key serialised onto one worker, offsets committed contiguously). If retry must not block and order matters, the design has to carry the ordering in the data: on failure, record that the key is blocked, divert all later events of that key to the same parking place, and release them in version order when the first succeeds.

**4.** By making every handler a conditional state transition on a per-aggregate version. Each event carries the aggregate ID and its version; the consumer stores the last applied version with the state, in the same transaction as the state change. Version less than or equal to stored: duplicate or stale, acknowledge and drop. Version exactly next: apply. Version further ahead: for full-state events apply anyway (the intermediate states are superseded); for delta events park until the gap fills, with a timeout and an alert. For events with no natural sequence, use an inbox table keyed by event ID for duplicate detection (D31, D32) — but note that event-ID deduplication alone does not detect staleness; only a version or a trustworthy source timestamp does, and timestamps from different hosts are not trustworthy enough for close events (D25). Also design the state so that early arrival is representable: `OrderShipped` before `OrderCreated` can upsert a stub row that `OrderCreated` later completes, rather than failing on a missing row.

**5.** Rarely. It is needed when the consumer's correctness depends on the relative order of events for *different* entities and that cannot be re-expressed per entity: a single matching-engine order book, a strictly sequenced audit journal, replicating a database's transaction log so that cross-row invariants hold at every point. The cost is that a total order needs a single sequencer: one partition, therefore one leader's append throughput and effectively one consumer thread per consumer group, no horizontal scaling, and a hot spot for availability. Alternatives that usually suffice: narrow the scope (per account, per instrument, per tenant); stamp events with a sequence from a single source and let consumers re-sequence only where needed; or carry transaction boundaries as metadata so consumers can apply per-entity streams and reason about consistency at transaction markers. When someone asks for global ordering, ask which invariant spans entities; most of the time there is none.

### What a weak answer misses

- "Use the order ID as key" and stopping there: no consumer-side version check, so redelivery, retry topics and replays still corrupt the view.
- That order must be defined at the source (version assigned in the database transaction), not by the time of `send()`.
- Partition-count changes remap keys.
- Retry topics reorder by design; blocking retry plus per-key parking is the order-preserving alternative.
- Event-ID deduplication detects duplicates, not staleness.

Related: C03 (FIFO groups), C10 (shard-ordered stream consumers), C40 (replay), D25 (clocks and IDs), D27 (outbox), D31 (duplicate processing), D32 (exactly-once limits), S35 (slow listener and rebalances), `System-design-prep/Interviews/04-solution-order-orchestration-saga.md` (retry topics reserved for order-insensitive consumers).

---

## C37 — A renamed field crashed five consumers

### The 60-second answer

An event schema is a public API with many callers the producer cannot see, and here it was changed like a private class. Renaming `phone` and changing the type of `age` are both breaking changes; with schemas copied between repositories nothing could reject them, and consumers found out in production — five by failing to deserialise, two (the lenient ones) by silently writing nulls, which is worse. The design: one source of truth for schemas (a registry, with schemas in a repository that has owners), a compatibility mode per subject chosen by who deploys first, compatibility checked in CI before merge and again by the registry at registration, producers that cannot auto-register in production, and a defined consumer behaviour for unreadable events (dead-letter and alert; never crash-loop, never write nulls). Breaking changes are made by expand-and-contract — add the new field, keep the old, migrate consumers, remove later — or, when the meaning changes, a new event version on a new topic with dual publishing for a bounded period.

### Mechanism from first principles

**Why a rename breaks.** Serialisation formats identify fields differently, and that determines what "rename" means:

| Format | Field identity on the wire | Rename | Type change int → string |
|---|---|---|---|
| JSON | The name, in every message | Old readers do not find `phone`; new name is an unknown property | Reader gets a string where it expects a number |
| Avro | Position in the writer's schema; reader resolves writer fields to its own by name | Reader cannot match the field unless it declares an alias | Not a permitted promotion; resolution fails |
| Protobuf | The field number | Wire-compatible in binary (name is not sent), but breaks JSON mapping and generated code | Different wire type; data is unreadable or misparsed |

With JSON and copied Java classes, the outcome depended on each consumer's mapper settings. Strict mappers (fail on unknown properties, or failing on the `age` type) threw on every message; the consumer retried the same record forever or stopped (S35). Tolerant mappers ignored the unknown `phoneNumber`, found no `phone`, and set the field to null — then the service wrote that null over a good phone number. The tolerant-reader habit protects against *additions*; against a rename it converts a loud failure into data corruption.

**Reader and writer schemas.** A message is written with one schema (the writer's) and read with another (the reader's). Compatibility is a statement about pairs:

```
BACKWARD:  new reader  can read data written with  old writer   -> upgrade CONSUMERS first
FORWARD:   old reader  can read data written with  new writer   -> upgrade PRODUCERS first
FULL:      both                                                 -> any order
*_TRANSITIVE: checked against ALL previous versions, not just the latest
```

A registry stores each schema version under a *subject* (by default `<topic>-value`), assigns an ID, and refuses a new version that violates the subject's compatibility mode. With the Confluent wire format each message carries a magic byte and the 4-byte schema ID, so a consumer fetches the exact writer schema and resolves it against its own reader schema; nobody has to guess.

**The two changes, classified.**

- `phone` → `phoneNumber`: for the old readers this is "field removed and an unrelated field added". Forward-incompatible unless `phone` had a default in the readers' schema (Avro) — and even then they read the default, i.e. no phone. In Avro a *new* reader can declare `"aliases": ["phone"]` to read old data; that helps backward compatibility only.
- `age` int → string: incompatible in both directions in Avro and Protobuf. Avro allows only widening promotions (int → long → float → double, and string ↔ bytes).

With five consumers owned by other teams, the producer inevitably deploys first, so the property needed was forward compatibility: old readers must be able to read new data. Neither change has it.

### Diagnosis

1. **Establish what changed and when.** Diff the producer's event class between releases; capture one message from before and after:

```bash
kafka-console-consumer --bootstrap-server $BS --topic customer-updated \
  --partition 0 --offset 1048570 --max-messages 4 --property print.timestamp=true
```

2. **Classify each consumer's failure.** Crash-looping consumers show the same offset repeatedly in logs with a deserialisation exception (for Jackson, `UnrecognizedPropertyException` for `phoneNumber` or `MismatchedInputException` on `age`), lag growing on the affected partitions, and no progress:

```bash
kafka-consumer-groups --bootstrap-server $BS --describe --group crm-sync    # CURRENT-OFFSET frozen, LAG rising
```

Silent consumers show no errors. Find them by data: rows whose phone became null after the release time.

```sql
SELECT count(*) FROM customer_profile
 WHERE phone IS NULL AND updated_at >= TIMESTAMP '2026-11-24 14:05:00';
```

3. **Inventory.** Who consumes the topic (consumer groups on the topic, ACLs), which copy of the class each has, and each one's unknown-field and null-handling settings. This inventory is usually the first time anyone has seen the full list of readers — which is the root problem.

4. **With a registry in place**, the equivalent question is answered before deployment:

```bash
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data "{\"schema\": $(jq -Rs . < customer-updated.avsc)}" \
  "$SR/compatibility/subjects/customer-updated-value/versions/latest?verbose=true"
# {"is_compatible":false,"messages":["... reader field 'phone' ... missing ...", "... type mismatch ... age ..."]}
```

### Fix

**Immediate mitigation.** Roll the producer back to the old shape (the fastest way to un-break five teams). For the stuck consumers, the rollback lets them proceed only after the bad records are skipped: route unreadable records to a dead-letter topic rather than hand-editing offsets. For the two silent consumers, stop them, repair the nulled rows from the source of truth (re-request current customer state, or replay corrected events with a version check, C36/C40), then restart.

**Durable design.**

*1. One source of truth.* Schemas live in a registry, and their source files in a repository with code owners from the producing team; consumers generate classes from the published schema instead of copying Java files.

```json
{
  "type": "record", "name": "CustomerUpdated", "namespace": "com.example.customer.v1",
  "fields": [
    {"name": "customerId", "type": "string"},
    {"name": "version",    "type": "long"},
    {"name": "phone",      "type": ["null", "string"], "default": null,
     "doc": "DEPRECATED: use phoneNumber. Still populated until 2027-03-31."},
    {"name": "phoneNumber","type": ["null", "string"], "default": null},
    {"name": "age",        "type": ["null", "int"],    "default": null}
  ]
}
```

*2. Compatibility per subject.* For a public event with many independently deployed consumers, and with replay in mind (C40), `FULL_TRANSITIVE`: every version can read and be read by every other.

```bash
curl -s -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "FULL_TRANSITIVE"}' "$SR/config/customer-updated-value"
```

*3. Enforcement in CI, then at the registry.* The pull request that changes a schema fails if it is incompatible; for Avro or JSON Schema through the registry's build plugin (compatibility-test goal against the registered versions), for Protobuf with `buf`:

```bash
buf lint
buf breaking --against '.git#branch=main'
```

*4. Producers cannot invent schemas in production.*

```properties
# producer
value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
schema.registry.url=https://schema-registry.internal:8081
auto.register.schemas=false      # registration is a CI/CD step, not a side effect of the first send
use.latest.version=true
```

*5. Consumers contain unreadable data.*

```java
// Spring Kafka: deserialisation failures become a handled error instead of a poll-loop crash
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaAvroDeserializer.class);
// plus a DefaultErrorHandler with a DeadLetterPublishingRecoverer; deserialisation errors are not retried
```

and after deserialisation, validate required business fields; a null where the contract says "present" is rejected to the dead-letter topic, not written.

**Making the breaking changes properly.**

- *Rename (`phone` → `phoneNumber`): expand and contract.* Release 1 adds `phoneNumber` with a default and populates both. Consumers migrate at their own pace; the registry and a consumer inventory show who is still on the old field. Release N stops populating and removes `phone` (legal under full compatibility because it has a default) after the announced date.
- *Type change (`age` int → string): do not change the type.* Add a new field with a new name (and ask why age is a string — a birth date is probably the right model), deprecate the old one, same sequence.
- *Semantic break (the event means something different):* a new event type and topic, `customer-updated-v2`, dual-published from the same outbox transaction for a bounded period; consumers move; v1 is retired after its last consumer has gone and retention has passed. Dual publishing has a cost — two schemas to keep consistent — so it gets an end date.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `BACKWARD` (registry default) | New consumers can read old data; allows deleting fields and adding optional ones | Consumers must upgrade before producers use a new schema | Few consumers under your control; stream-processing state |
| `FORWARD` | Producers deploy first; old consumers keep working | New consumers may not read old data (replay) unless transitive | Many independent consumers, short retention |
| `FULL_TRANSITIVE` | Any deploy order, any replay | Only optional fields with defaults can be added or removed; evolution is slower | Public domain events, long retention |
| `NONE` | No friction | No protection — the scenario | Development topics only |
| Avro + registry | Compact; strong, checkable resolution rules; defaults | Needs registry at run time (cached); less readable on the wire | Kafka-centric estates |
| Protobuf | Field numbers make renames wire-safe; good tooling (`buf`) | No required fields; unset and default are easy to confuse | Estates already on gRPC |
| JSON Schema | Human-readable; easy adoption | Larger; compatibility depends on open or closed content models; weakest guarantees | External or web-facing consumers |
| New topic per major version | Clean break; old consumers untouched | Dual publishing, ordering across topics, migration project | Semantic changes |

### How the fix itself can fail

- **Registry as a dependency.** Producers and consumers need it at start to resolve IDs (cached afterwards). Guardrail: run it highly available, treat it as tier-0, and make clients fail clearly at start rather than at the first message.
- **Compatibility checks pass, semantics break.** The registry checks structure. Changing `amount` from cents to dollars, or reusing a field for a new meaning, passes every check. Guardrail: schema review by owners, documented field semantics, consumer-driven contract tests for important consumers.
- **Defaults that lie.** Making everything optional with defaults satisfies full compatibility while letting a consumer read "no phone" when the truth is "phone moved". Guardrail: expand-and-contract with both fields populated; consumers validate business-required fields.
- **Dual publishing forever.** Guardrail: deprecation date in the schema documentation, a consumer inventory, and a metric per schema version in use.
- **Dead-letter topics nobody reads.** Unreadable events pile up silently. Guardrail: alert on dead-letter rate, ownership and a replay procedure (C02).
- **Subject-per-topic with several event types.** Putting multiple record types in one topic needs a different subject naming strategy, and old consumers must then skip types they do not know; decide this deliberately.

### Follow-ups

**1.** Backward compatibility: a consumer using the new schema can read data written with the previous schema. Consumers upgrade first; once all can read both, producers start writing the new one. It is also the property a *new* consumer needs to read old data in the log. Forward compatibility: a consumer using the previous schema can read data written with the new schema. Producers upgrade first; consumers follow when they want the new fields. Full: both hold, so either side can go first. The plain modes compare only with the latest registered version; the transitive variants compare with all versions, which matters whenever messages older than one schema version are still in the topic or in an archive. Choosing is a statement about deployment order: where the producer cannot coordinate with its consumers — the normal case for domain events — you need forward (or full) compatibility; where one team owns both ends, backward is enough. `NONE` disables checking.

**2.** Avro: adding a field with a default is compatible both ways; adding one without a default is forward-compatible only (old readers ignore it, new readers cannot read old data); removing a field is backward-compatible, and forward-compatible only if old readers have a default for it; renaming needs an alias in the reader and is otherwise a remove plus add; type changes are limited to the defined promotions; adding an enum symbol is not forward-compatible unless the reader's enum declares a default symbol. Protobuf: adding fields with new numbers is safe; removing is safe if the number (and name) is `reserved` so it is never reused; renaming is safe on the binary wire but not for JSON encoding or source code; changing a field number is never safe; type changes are safe only within compatible groups (for example among `int32`, `int64`, `uint32`, `uint64`, `bool`) and otherwise corrupt data; moving fields into or out of a `oneof` is risky. JSON: adding an optional property is safe only if readers ignore unknown properties (open content model); removing an optional property is safe only if readers do not require it; renames and type changes are always breaking; with JSON Schema, `additionalProperties: false` makes additions forward-incompatible.

**3.** Never in place. If the meaning is unchanged and only the shape changes, expand and contract within the same subject: add the new field alongside the old with a default, populate both, announce a removal date, track which consumers still read the old field, then remove. If the meaning changes or the structure cannot be bridged, publish a new version as a new subject and topic (`…-v2`), write both from the same transaction via the outbox so they cannot diverge (D27), give consumers a migration window, and retire the old topic once consumer groups have left and retention has expired. Keep ordering in mind: a consumer switching topics must not process an event twice or miss one, so it switches at a known point (a version or timestamp) and relies on idempotent, version-checked handling (C36). In both cases the change is a managed migration with an owner, a consumer inventory and an end date, not a commit.

**4.** In four places, earliest first. In the pull request: a CI job that runs the compatibility check of the changed schema against the registered versions and blocks the merge; this is where the developer gets fast feedback. At registration: the registry rejects incompatible versions (HTTP 409) under the subject's mode, with registration performed by the deployment pipeline. At the producer: auto-registration disabled in production so an unreviewed schema cannot appear with the first message. At the broker or consumer: some platforms can validate that a record's schema ID is registered for the topic (a vendor feature — verify what yours offers), and consumers validate what they read. Governance sits around this: code owners on the schema repository, a default compatibility mode set globally so new subjects are not `NONE`, and restricted permissions on changing a subject's mode — otherwise the first team blocked by a check sets it to `NONE`.

**5.** Neither stop nor guess. Catch deserialisation and validation failures per record; publish the raw bytes with the error, topic, partition, offset and schema ID to a dead-letter topic; commit past the record; raise a metric and alert on any non-zero rate — one unreadable event is a contract violation someone must look at. Do not retry a deserialisation failure: it is deterministic. Do not default missing required fields to null and write them. Where per-key order matters (C36), skipping one event breaks the sequence for that key, so park later events for that key or mark the aggregate as needing repair, rather than applying a later delta on a missing base. If the failure rate is high — every record fails — pause the consumer rather than dead-lettering the whole topic: that is a broken deployment, not poison data (C02 makes the same distinction for queues). After the fix, replay the dead-letter topic through the normal, idempotent handler.

### What a weak answer misses

- Choosing the compatibility mode from who deploys first; the default (`BACKWARD`) assumes consumers upgrade first, which is the wrong assumption for many-consumer events.
- The silent-null consumers are the worse failure, and tolerant reading is what caused it.
- Transitive modes for long retention and replay.
- Structural compatibility does not catch semantic changes.
- Checks in CI *and* at registration, with auto-registration off in production.

Related: C36 (versions and ordering), C39 (event catalogue and ownership), C40 (replay reads old schemas), C02 (poison messages versus broken dependency), D27 (outbox for dual publishing), D40 (expand and contract for database schemas), S35 (poison message stalls a listener), S37 (removing an API field broke partners).

---

## C38 — Event sourcing: the read model is behind, and rebuilding takes three days

### The 60-second answer

These are the three standing costs of event sourcing, and each has a known answer. Staleness: projections are asynchronous by design, so decide consistency per view — for the user's own screen, return the aggregate's new version from the command and have the read side wait until the projection has reached it (or update that one view in the same transaction as the event append); everything else stays eventually consistent. Rebuild: three days for 4 billion events is about 15,000 events a second, which is one thread writing row by row; replay is parallel per aggregate, so partition the stream, bulk-load into a *new* projection alongside the old one, catch up, verify and switch. Snapshots shorten aggregate loading and can seed projections that depend only on current state. Deletion: an append-only log cannot forget, so personal data must never be in it in the clear — either keep it in a separate mutable store referenced by ID, or encrypt it per data subject and delete the key (crypto-shredding), and then also purge every derived copy. And the judgement: event sourcing is worth this only where the history is the product — ledgers, audit-bound and temporal domains — not as a default persistence style.

### Mechanism from first principles

**The shape of the system.**

```
command -> load aggregate (snapshot + events since) -> decide -> append events (expected version check) -> ack
                                                                     |
                                                 event store (append-only, ordered per aggregate)
                                                                     |  asynchronous
                                          +--------------------------+--------------------------+
                                          v                          v                          v
                                   projection A               projection B               other services
                                (account summary)          (search index)              (via published events)
                                   checkpoint: position 3,999,812,004   <- "how far have I applied"
```

The write side's truth is the event sequence per aggregate; a read model is a fold over events, materialised into a query-friendly store, with a checkpoint. The lag between append and projection is the propagation delay plus the projector's batch interval plus its backlog — typically tens of milliseconds to seconds. A user who saves and immediately reloads reads the projection before their event has been applied.

**Rebuild arithmetic.** Three days is 259,200 s. 4,000,000,000 / 259,200 ≈ 15,400 events per second. That number is the signature of a single-threaded projector doing one database round trip per event (at about 65 µs per event there is no room for anything else). Events of different aggregates commute for a per-aggregate projection, so the work partitions cleanly:

| Approach | Throughput | Time for 4 billion |
|---|---|---|
| 1 thread, row-at-a-time | 15,400/s | 72 h |
| 32 partitions by aggregate hash, row-at-a-time | ~490,000/s if the sink scales linearly | 2.3 h |
| Same, realistic (sink contention, index maintenance) at 150,000/s | | 7.4 h |
| Fold in memory per aggregate, write only final rows in bulk | bounded by read rate of the store | hours, and far fewer writes |

The last row is the important observation: a projection of *current* state needs one row per aggregate, not one write per event. With 50 million accounts, 4 billion events is an average of 80 events per account; folding in memory and writing 50 million final rows with bulk loading is 80 times fewer writes than replaying every intermediate state.

**Snapshots.** A snapshot is the aggregate's folded state at version N, stored so that loading reads the snapshot plus events after N. It addresses command latency for long streams: an account with 100,000 events at 20 µs each takes 2 s to load; with a snapshot every 500 events it is under 10 ms. Snapshots are a cache — derived, disposable, versioned by the code that produced them. They help projection rebuilds only when the projection can be computed from aggregate state (then seed from snapshots and replay only the tail), or when the projection itself is checkpointed and snapshotted so a later rebuild starts from a known-good point before the bug.

**Why the log cannot delete.** Immutability is the feature: events are the audit record, they are replicated, archived and backed up, and consumers hold copies. Rewriting one event means rewriting history in every one of those places. So erasure has to be designed in as either "the personal data was never in the event" or "the event's personal data is unreadable without a key we can destroy".

### Diagnosis

1. **Quantify the lag users see.** Per projection, export `head position − checkpoint position` and the age of the last applied event; plot p50/p99 of append-to-visible time. Correlate "I don't see my change" reports with it. If lag is normally 200 ms and spikes to 5 s, the problem is spikes (backlog, slow sink), not the architecture.

```sql
SELECT p.name,
       (SELECT max(global_position) FROM events) - p.position AS lag_events,
       now() - p.updated_at                                   AS since_last_apply
  FROM projection_checkpoint p;
```

2. **Find the rebuild bottleneck.** Measure each stage separately on a sample of 10 million events: read from the store (events/s with no handler), deserialise and upcast, handler logic, sink writes. Almost always the sink dominates: single-row statements, a commit per event, secondary indexes maintained during load. Check whether the projector uses one thread and whether events are fetched in small pages.

3. **Scope the bug.** Which event types and time range did the faulty projection logic affect? If only `LimitChanged` after a given release was mishandled, the affected aggregates are a small set that can be rebuilt individually:

```sql
SELECT DISTINCT aggregate_id FROM events
 WHERE event_type = 'LimitChanged' AND recorded_at >= TIMESTAMP '2026-10-02 00:00:00';
```

4. **Locate personal data.** Inventory which event types carry personal data, in which fields, and every place events are copied: projections, snapshots, published topics, archives, backups, search indexes, logs, analytics exports. The deletion design is only as good as this list.

5. **Stream-length distribution.** `SELECT aggregate_id, count(*) ... GROUP BY 1 ORDER BY 2 DESC LIMIT 20` shows whether a few aggregates are pathological (snapshot candidates, or a modelling problem — an aggregate that never ends).

### Fix

**1. Read-your-writes, per view.** The command returns the version it produced; the client sends it with the next read; the read side waits briefly for the projection to reach it and otherwise answers from the write model.

```java
@PostMapping("/accounts/{id}/address")
ResponseEntity<Void> changeAddress(@PathVariable String id, @RequestBody ChangeAddress cmd) {
    long version = accounts.handle(id, cmd);                    // append with expected-version check
    return ResponseEntity.noContent().header("ETag", "\"" + version + "\"").build();
}

@GetMapping("/accounts/{id}")
AccountView get(@PathVariable String id,
                @RequestHeader(value = "X-Min-Version", required = false) Long minVersion) {
    if (minVersion == null) return views.find(id);                         // eventual consistency is fine
    return views.awaitVersion(id, minVersion, Duration.ofMillis(500))      // poll or LISTEN/NOTIFY on the projection
                .orElseGet(() -> AccountView.from(accounts.load(id)));     // fallback: fold the aggregate itself
}
```

Where the event store is a relational database, the simplest option for the owner's own view is an *inline* projection: update that one table in the same transaction as the append. Keep it to the few views that need it; every inline projection adds write latency and couples write availability to that table.

**2. Rebuild as a blue/green projection.**

```
1. create account_summary_v2 (no secondary indexes), new projector code, own checkpoint
2. backfill: N workers, worker i handles aggregates where hash(aggregate_id) % N = i,
   reading that slice in order, folding in memory, bulk-writing (COPY / multi-row batches)
3. build indexes, analyse
4. catch-up: v2 projector tails live events from the backfill's end position until lag ~ 0
5. verify: row counts, checksums on a sample, shadow-read comparison against v1 for unaffected aggregates
6. switch reads (view/alias/feature flag); keep v1 for a rollback window; drop v1
```

The event table that makes per-aggregate slicing and ordering cheap:

```sql
CREATE TABLE events (
    global_position  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aggregate_id     UUID        NOT NULL,
    version          INT         NOT NULL,              -- 1,2,3... per aggregate
    event_type       TEXT        NOT NULL,
    schema_version   INT         NOT NULL,
    payload          JSONB       NOT NULL,
    recorded_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (aggregate_id, version)                      -- optimistic concurrency: a conflicting append fails
);

CREATE TABLE snapshots (
    aggregate_id     UUID  NOT NULL,
    version          INT   NOT NULL,
    state_version    INT   NOT NULL,                    -- version of the snapshot format / fold code
    state            JSONB NOT NULL,
    PRIMARY KEY (aggregate_id, state_version)
);
```

**3. Upcasting for old events.** Stored events are never rewritten; old versions are converted to the current shape as they are read, by a chain of small pure functions.

```java
interface Upcaster { boolean applies(String type, int version); JsonNode upcast(JsonNode payload); int toVersion(); }

final class AccountOpenedV1toV2 implements Upcaster {           // v2 split "name" into given/family
    public boolean applies(String type, int v) { return type.equals("AccountOpened") && v == 1; }
    public int toVersion() { return 2; }
    public JsonNode upcast(JsonNode p) {
        ObjectNode o = p.deepCopy();
        String[] parts = o.remove("name").asText().split(" ", 2);
        o.put("givenName", parts[0]).put("familyName", parts.length > 1 ? parts[1] : "");
        return o;
    }
}
// On read: apply matching upcasters repeatedly until the payload is at the current version, then deserialise.
```

**4. Personal data.** Preferred: keep it out. Events carry `customerId` and non-personal facts; name, address and contact details live in a mutable profile store that supports deletion. Where personal data must be in events, encrypt those fields with a per-subject data key held in a key table (itself wrapped by a KMS key); erasure deletes the key.

```java
byte[] key = subjectKeys.find(customerId)                        // absent => subject was erased
        .orElseThrow(() -> new SubjectErasedException(customerId));
// AES-GCM per field; store key id + nonce + ciphertext in the payload.
// Projectors catch SubjectErasedException and project a tombstoned/anonymised row.
```

Erasure is then a procedure: delete the key; delete or anonymise the subject's rows in every projection; drop snapshots containing their data; publish a `CustomerErased` event so downstream services do the same; confirm key-store backups age out within the legal deadline. Have counsel confirm that key destruction satisfies the applicable regulation for your case.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Version token + wait on read | Read-your-writes without coupling writes to projections | Client must carry the token; read latency up to the wait | Default for the user's own views |
| Inline (synchronous) projection | Always consistent view | Slower writes; write path fails if the view fails; only works with a shared transactional store | One or two critical views |
| Read from write model as fallback | Correctness when the projection lags | Load on the write store; only for single-aggregate reads | Detail pages, not lists |
| Optimistic UI | Feels instant, no backend change | Lies if the command later fails | Low-stakes edits |
| Snapshots | Fast aggregate load | Another artefact to version and invalidate | Long streams (thousands of events) |
| Parallel blue/green rebuild | Hours, not days; safe switch and rollback | Double storage during rebuild; verification work | Every projection change |
| Crypto-shredding | Erasure without rewriting history | Key management; every derived copy still needs purging; erased events cannot be replayed fully | Personal data unavoidably in events |
| Personal data outside the log | Simple deletion; smaller events | History of personal data is not event-sourced; joins at read time | Preferred where history of those fields is not required |

### How the fix itself can fail

- **Waiting on a projection that is down.** The read blocks to the timeout for every request. Guardrail: short timeout, fallback to the write model, circuit-break the wait when projection lag exceeds a threshold.
- **Parallel rebuild breaks cross-aggregate projections.** A view that joins two aggregates (transfers between accounts) is not partitionable by one aggregate ID. Guardrail: partition by the projection's own key, or rebuild that view in global order, or redesign it as two per-aggregate views.
- **Switch-over with a gap.** Cutting reads to v2 before catch-up completes shows users old data. Guardrail: switch only when v2's checkpoint is within the normal lag bound, verified automatically.
- **Stale snapshots.** A fold-logic bug baked into snapshots survives the fix. Guardrail: snapshot format version tied to the code; on change, ignore old snapshots and rebuild them lazily.
- **Upcaster chain rot.** Ten versions of chained upcasters slow replay and hide bugs. Guardrail: tests with stored fixtures of every historical version; occasionally migrate by copy-and-transform into a new stream, keeping the original until verified.
- **Key store is now critical data.** Losing the key table erases everyone. Deleting a key but restoring it from a backup un-erases someone. Guardrail: replicate and back up the key store with a retention shorter than the legal erasure deadline, and audit deletions.
- **Side effects on replay.** A projector that also sends notifications re-sends them during a rebuild (C40). Projectors must be pure state builders.

### Follow-ups

**1.** Offer consistency per view rather than globally. The standard mechanism is a version (or log position) token: the command's response carries the aggregate version it wrote; the client includes it on subsequent reads; the query side checks whether the projection for that aggregate has reached the version and, if not, waits a few hundred milliseconds (polling, or a notification from the projector) before falling back. Fallbacks: read the single aggregate from the write model by folding its events; or return the command's resulting state in its response so the client does not need to read at all. For the handful of views where staleness is unacceptable, project synchronously in the append transaction. Purely client-side, an optimistic update hides the delay but must be reconciled. What I would not do is make all projections synchronous: that removes the scaling and isolation that justified separating reads from writes. This is the same session-consistency problem as reading from replicas (D15, S20), with the event version playing the role of the log sequence number.

**2.** They attack different costs. Snapshots bound the number of events folded to load one aggregate, which keeps command handling fast for long-lived streams and makes any per-aggregate recomputation cheap. For projections, snapshots help when the view is a function of current aggregate state: seed the new projection from the latest snapshots and apply only later events. Parallel replay attacks elapsed time: events of different aggregates are independent for per-aggregate views, so split by aggregate hash across workers, each preserving order within its slice; fold in memory and write final rows in bulk into a table without secondary indexes, then index. With the scenario's numbers, 32 workers at the measured single-thread rate bring 72 hours to a little over 2 hours in the ideal case, and to well under a day realistically. Add projection checkpoints with periodic backups so a future fix can restart from a known-good position, and narrow rebuilds to affected aggregates when the bug's scope allows. Finally, build new alongside old and switch, so the duration of the rebuild is not an outage.

**3.** Events are immutable, so the stored bytes do not change; the interpretation does. Every event has a type and a schema version. Additive changes (a new optional field) need nothing more than tolerant deserialisation with defaults. Structural changes get an upcaster: a function from version n to n+1 applied as events are read, chained up to the current version, so aggregates and projectors only ever see the current shape. When meaning changes, introduce a new event type and keep handling the old one — do not reinterpret old facts. When the chain becomes a burden, migrate the stream: copy-transform into a new store or stream with the events rewritten in the current shape, verify, switch, and retain the original as archive. Rules that prevent pain later: events record what happened in domain terms, not a dump of the entity; never change the meaning of an existing field; keep a fixture of every historical version in the test suite and replay a production sample in CI before releasing fold or upcaster changes. This is the event-store face of schema evolution in C37.

**4.** Two designs, often combined. Keep personal data out of the log: events reference the subject by an opaque ID and carry only non-personal facts; personal attributes live in a separate store that can update and delete. Or crypto-shredding: encrypt personal fields with a key unique to the data subject, stored outside the event store; to erase, destroy the key, after which the ciphertext in events, archives and backups is unreadable. In both cases erasure must also reach derived data: projections, snapshots, search indexes, caches, downstream consumers' copies, exports and logs — so publish an erasure event and make handling it part of every consumer's contract. Code must tolerate erased subjects: replay yields an anonymised placeholder rather than an exception. If the log is a Kafka topic, compaction with tombstones can physically remove a key's records, but only for topics modelled as latest-state-per-key, not for event histories. Two cautions: pseudonymous IDs can still be personal data if they can be linked back, and whether key destruction counts as erasure is a legal determination to confirm, not assume.

**5.** Domains where the sequence of changes is itself required, not incidental. Financial ledgers and accounts, where the balance is by definition the sum of entries and corrections are new entries. Regulated processes needing a complete, tamper-evident audit trail of who decided what and when. Domains with temporal questions — "what did we believe on 3 March?", retroactive corrections, replaying a policy change against history. Complex workflows where debugging requires the exact path taken, and collaborative or offline-capable systems that merge streams of intent. It also suits cases where many different read models must be derived from the same facts and new ones are expected. It is a poor fit for plain create-read-update-delete data, for teams without experience of eventual consistency, where ad-hoc querying of current state is the main workload, and where personal data dominates. The costs are permanent: versioned events forever, projections to operate, rebuild tooling, eventual consistency in the user interface. A middle path is often right — state stored conventionally, plus an outbox of domain events (D27) and an audit table — and event sourcing confined to the one bounded context that needs it.

### What a weak answer misses

- Consistency chosen per view; the version-token mechanism and its fallback.
- The arithmetic showing the rebuild is single-threaded and sink-bound, and that current-state views need one write per aggregate, not per event.
- Snapshots are for aggregate loading; they are not by themselves a rebuild strategy.
- Erasure must reach projections, snapshots, backups and downstream copies, and the key store becomes critical.
- A clear statement of where event sourcing is not worth it.

Related: C36 (per-aggregate versions), C37 (schema evolution), C40 (replay without side effects), D15 (read-your-writes), D27 (outbox as the lighter alternative), D32 (exactly-once limits), D38 (bulk ingest), S20 (stale replica reads).

---

## C39 — Nobody can draw the flow any more

### The 60-second answer

The diagnosis is that a business process with ordering, deadlines and compensation has been implemented as an emergent property of forty services reacting to each other. Choreography is the right tool for independent reactions to a fact — send the email, update search, feed analytics. It is the wrong tool for a process someone must be able to state, monitor and change, because the process then exists nowhere: no single place holds its state (so a stuck order cannot be located), no single place owns its rules (so "cancel within five minutes" touches nine teams), and nothing prevents two services from being wired into a cycle. The way forward is not a rewrite. First make the flow visible: a process identifier and causation chain on every event, trace context through the broker, and a passive process monitor that builds a per-order timeline and alerts on stalls. Then give the order process an explicit owner — an orchestrator holding state, timers and compensation — and migrate it one step at a time, converting "reacts to event" into "handles a command and replies", while leaving genuinely independent subscribers on events. Loop prevention and an event catalogue with ownership are the hygiene that keeps the remainder healthy.

### Mechanism from first principles

**Where the process lives.**

```
Choreography: the flow is implicit in subscriptions       Orchestration: the flow is explicit in one place

OrderPlaced -> Payment -> PaymentTaken -> Stock            +---------------- Order process ----------------+
   -> StockReserved -> Shipping -> ...                     | state: AWAITING_STOCK   deadline: 12:05:00    |
   -> Loyalty -> PointsAdded -> Pricing                    | 1 AuthorizePayment  -> reply                  |
        ^-- PriceAdjusted <------+   (cycle)               | 2 ReserveStock      -> reply                  |
                                                           | 3 CreateShipment    -> reply                  |
"Where is order 42?"  -> ask 11 teams                      | on cancel/timeout: compensate 2, 1 in reverse |
"Add cancel in 5 min" -> 9 services learn the rule         +-----------------------------------------------+
                                                           events still published for independent reactions
```

In choreography each service knows only "when I see X, I do Y and emit Z". The end-to-end process is the transitive closure of those rules. That gives low coupling at design time — a new subscriber needs nobody's permission — and high coupling at change time, because the sequence, the timeouts and the undo logic are smeared across every participant.

**Why loops appear.** A loop needs only two rules that are individually reasonable: Pricing recalculates on `PointsAdded` and emits `PriceAdjusted`; Loyalty recalculates on `PriceAdjusted` and emits `PointsAdded`. Nothing in either service's code or tests shows the cycle; it exists only in the union of subscriptions. It becomes infinite when handlers emit on *receipt* rather than on *change*: if recalculation produces the same value, a handler that emits anyway keeps the cycle alive forever, at the full speed of the broker.

**Why stuck orders are unlocatable.** With 11 services in the chain there are 10 asynchronous hand-offs. Each can fail in at least four ways: the event was never published (D27), it is in a dead-letter topic, the consumer is lagging, or the consumer handled it and decided to do nothing. Finding one order means checking up to 10 hand-offs × several failure modes across eleven teams' logs. No component is waiting for the order, so no timeout fires: silence is indistinguishable from slowness.

**Reliability arithmetic.** If each hop completes within its expected time 99.9% of the time, an 11-step chain completes on time 0.999^11 ≈ 98.9% of the time: about 1.1% of orders stall somewhere. At 200,000 orders a day that is roughly 2,200 orders a day with nobody responsible for noticing.

**Why "cancel within five minutes" is hard.** It is a cross-cutting rule with a clock: for five minutes after placement, any progress must be reversible, and a cancel must undo exactly the steps completed so far, in reverse, even while later steps are in flight. In choreography every service that acts in that window must learn about cancellation, handle a cancel arriving before, during or after its own action, and emit its own undo events — nine implementations of one rule, each of which can race with the others. In an orchestrator it is one timer, one state check and one compensation list.

### Diagnosis

1. **Draw the actual graph.** Build it from data, not from interviews: topics, their producers (ACLs, client IDs, schema ownership) and their consumer groups.

```bash
kafka-topics --bootstrap-server $BS --list
kafka-consumer-groups --bootstrap-server $BS --describe --all-groups \
  | awk 'NR>1 && $2!="" {print $1, $2}' | sort -u            # group -> topic edges
kafka-acls --bootstrap-server $BS --list                      # who may write to what
```

Add "service S consumes topic T and produces topic U" edges from each service's declared contract (AsyncAPI documents if they exist, otherwise code search), then run cycle detection on the service-level graph. Every cycle is a potential loop; every event type with more than one producer is an ownership problem.

2. **Detect a live loop.** Symptoms: a sudden, sustained step in produce rate on two topics, mirrored one to one; consumer lag growing with no rise in business volume; the same aggregate ID appearing thousands of times.

```bash
kafka-console-consumer --bootstrap-server $BS --topic price-adjusted --max-messages 20000 \
  --property print.key=true | cut -f1 | sort | uniq -c | sort -rn | head
#   9412 o-88231      <- one order, thousands of events
```

3. **Measure process health.** For a sample of orders, reconstruct the timeline from each service's events by order ID. What fraction completes? Where do the others stop? What is the distribution of time per hand-off? If this cannot be produced in an afternoon, that is the finding.

4. **Classify every subscription** as either *process step* (the order cannot complete without it; it has ordering, a deadline or an undo) or *reaction* (the order does not care whether it happens). The first group is what an orchestrator should own; the second stays choreographed.

5. **Classify the events** (follow-up 4): which are thin notifications causing call-backs, which carry state, which are really commands in disguise (`PleaseReserveStock` published as an "event" with exactly one intended consumer).

### Fix

**Step 0 — stop the loop.** Pause one of the two consumers, deploy the "emit only on change" fix, drain or skip the backlog, resume.

**Step 1 — a standard envelope, enforced by the shared messaging library.**

```json
{ "eventId": "0f1c…", "type": "PriceAdjusted", "occurredAt": "2026-11-30T12:00:03Z",
  "processId": "order-88231",        "correlationId": "req-7a2…",
  "causationId": "<eventId of the event that caused this one>",
  "hops": 3, "producer": "pricing", "payload": { } }
```

plus W3C Trace Context (`traceparent`, `tracestate`) in the message headers so traces continue across the broker.

**Step 2 — loop guards in every handler.**

```java
public void on(Envelope<PointsAdded> in) {
    if (in.hops() >= MAX_HOPS) {                                   // e.g. 10: no legitimate chain is longer
        deadLetter.publish(in, "hop limit exceeded"); metrics.count("hop_limit"); return;
    }
    if (!inbox.firstTime(in.eventId())) return;                    // idempotent on event id (D31)

    Price before = prices.get(in.payload().orderId());
    Price after  = pricing.recalculate(before, in.payload());
    if (after.equals(before)) return;                              // no state change => no event. This breaks cycles.

    prices.save(after);
    outbox.add(Envelope.caused(in)                                 // copies processId/correlationId, sets causationId,
            .type("PriceAdjusted").hops(in.hops() + 1)             // increments hops
            .payload(new PriceAdjusted(after)));
}
```

**Step 3 — a passive process monitor.** A service that subscribes to all order-related topics, stores a timeline per `processId`, and holds the *expected* flow as data: after `OrderPlaced`, `PaymentTaken` within 60 s; after `StockReserved`, `ShipmentCreated` within 10 min. It answers "where is order 42?" and alerts on overdue steps. It changes no behaviour, so it is safe to deploy first, and it is the specification the orchestrator will later execute.

**Step 4 — orchestrate the order process, one step at a time (strangler).** Start with the requirement that forced the issue: the orchestrator owns the five-minute cancel window. Sketch using Temporal's Java SDK (a database-backed state machine as in the existing saga sheet is equally valid):

```java
@WorkflowInterface
public interface OrderWorkflow {
    @WorkflowMethod void run(Order order);
    @SignalMethod  void cancel(String reason);
}

public class OrderWorkflowImpl implements OrderWorkflow {
    private final OrderActivities act = Workflow.newActivityStub(OrderActivities.class,
            ActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofSeconds(30)).build());
    private boolean cancelled;

    @Override public void cancel(String reason) { cancelled = true; }

    @Override public void run(Order order) {
        Saga saga = new Saga(new Saga.Options.Builder().build());
        try {
            act.authorizePayment(order);  saga.addCompensation(act::voidPayment, order);
            act.reserveStock(order);      saga.addCompensation(act::releaseStock, order);

            // The whole rule, in one place: hold for 5 minutes unless cancelled first.
            boolean cancelRequested = Workflow.await(Duration.ofMinutes(5), () -> cancelled);
            if (cancelRequested) { saga.compensate(); act.publishOrderCancelled(order); return; }

            act.capturePayment(order);    // pivot: from here on, forward recovery only
            act.createShipment(order);
            act.publishOrderConfirmed(order);          // event for independent reactions
        } catch (ActivityFailure e) {
            saga.compensate();
            act.publishOrderFailed(order);
        }
    }
}
```

Each activity initially just publishes the existing event and waits for the existing reply event, so participants do not change on day one; over time they are converted to explicit commands with idempotent handling (D30, D31). Loyalty, notifications, search and analytics keep subscribing to `OrderConfirmed` and never appear in the workflow.

**Step 5 — governance.** An event catalogue generated from AsyncAPI documents in each repository: every event type has exactly one owning producer, a schema under compatibility rules (C37), and a list of known consumers. CI runs cycle detection on the catalogue graph and fails a change that introduces a cycle without an explicit waiver.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Choreography | Loose design-time coupling; easy to add subscribers; no central component | Process is implicit; hard to observe, change, time out or compensate; cycles possible | Independent reactions to facts; short flows of two or three steps |
| Orchestration | Explicit state, deadlines, compensation; one place to look and to change | Orchestrator is a critical service; risk of logic drifting into it; participants coupled to its commands | Multi-step processes with ordering, time limits or undo |
| Workflow engine (Temporal, Step Functions, Camunda/Zeebe) | Durable timers, retries, history and visibility built in | A platform to run or buy; programming-model constraints (determinism) | Several processes; long-running or human steps |
| Home-grown state table + outbox | No new platform; fits existing database skills | You build timers, retries and visibility yourself | One or two processes; see the existing saga sheet |
| Process monitor only | Visibility with no behavioural change | Detects stalls but cannot fix them or enforce deadlines | First step, and permanently for flows left choreographed |
| Hybrid | Each tool where it fits | Needs a clear rule for which is which | The normal end state |

### How the fix itself can fail

- **The orchestrator becomes the monolith.** Business rules of payment, stock and shipping migrate into the workflow. Guardrail: the orchestrator sequences and decides only on outcomes; domain logic stays in participants (N12 is the gateway version of the same failure).
- **Double driving during migration.** A step is triggered both by the old event subscription and by the new command. Guardrail: migrate one step at a time behind a flag, with idempotent participants keyed on process and step.
- **Orchestrator availability.** If it is down, no order progresses. Guardrail: durable state, horizontal scaling, and deadlines persisted so they fire after recovery.
- **Hop limits that cut real flows.** A legitimate long chain hits the limit and events are dead-lettered. Guardrail: limit set well above the longest known chain, alert on any hit, treat hits as design feedback.
- **Emit-on-change with non-deterministic recalculation.** Floating-point or timestamp differences make "changed" always true. Guardrail: compare business-significant fields only.
- **Catalogue rot.** A hand-maintained catalogue is wrong within a quarter. Guardrail: generate from code and broker metadata; fail CI when they disagree.
- **Compensation that fails.** Undo steps are themselves remote calls. They must be retried until they succeed and escalate to a human when they cannot (D30).

### Follow-ups

**1.** Choreography: each service reacts to events and emits its own; there is no coordinator. It buys autonomy — teams add consumers without changing producers — good availability characteristics, since there is no central component, and natural fit for fan-out. It costs global understanding: the process is nowhere written down, changes to sequence or rules require coordinated changes across participants, there is no natural owner for timeouts or compensation, monitoring needs correlation across everything, and cyclic dependencies can form unnoticed. Orchestration: one component holds the process state and tells participants what to do. It buys an explicit, testable definition, a single place to query and alter, straightforward deadlines and compensation in reverse order, and participants that are simple command handlers. It costs a critical component, coupling of participants to the orchestrator's contract, and the temptation to centralise domain logic. The practical rule: orchestrate what is a process (ordered steps, a deadline, an undo, someone accountable for completion); choreograph what is a reaction (the originator does not care whether or when it happens). Most systems need both.

**2.** Prevention, in order of strength. Design: events state facts owned by one producer; requests for action are commands addressed to one handler; a service does not emit a fact in response to a fact unless its own state changed. That rule alone terminates cycles, because a cycle converges as soon as a recalculation is a no-op. Idempotent handlers so that a repeated event causes no new emission. Metadata: every event carries a causation ID and a hop counter incremented on each derived event; handlers refuse beyond a limit and dead-letter with an alert. Structure: a catalogue of who produces and consumes what, with automated cycle detection in CI. Detection at run time: alert on produce-rate anomalies per topic relative to business volume, on the number of events per process ID exceeding a bound, and on two topics whose rates move in lockstep. And a kill switch: the ability to pause a specific consumer group quickly. Per-consumer rate limits contain the damage but do not fix it.

**3.** Give the process an identity and propagate it. Every command and event carries the process ID (the order ID is fine), a correlation ID for the originating request, and the causation ID of its immediate trigger; the messaging library copies them automatically so no team has to remember. Propagate W3C Trace Context through message headers so distributed traces link producer and consumer spans — bearing in mind that a process lasting hours or days is not one trace, which is why the process ID matters more than the trace ID. On top of that, keep process state somewhere queryable: with orchestration it is the orchestrator's own state and history; without it, a process monitor that consumes all relevant events and maintains a timeline per process. Define expected durations per step and alert on overdue instances, not just on error rates — a stalled order produces no error. Expose business-level metrics: orders in each state, age of oldest in each state, completion rate and time. Finally, give support staff a "where is order X" view; if they have one, engineers stop being the query interface.

**4.** Following Fowler's distinction. *Event notification*: a thin event saying something happened, with an ID; consumers call the producer back for details. Minimal schema coupling, but run-time coupling and load on the producer, and the consumer may read a newer state than the event described. *Event-carried state transfer*: the event carries the data consumers need, so they keep their own copy and do not call back. Better autonomy and availability, at the cost of larger events, a wider public schema to evolve (C37), duplicated data and eventual consistency. *Event sourcing*: events are the system of record for the producer itself (C38) — an internal persistence choice, and those internal events should generally not be published as-is. *CQRS* separates write and read models and often accompanies the others. Two further distinctions matter for coupling: domain events (business facts in business language) versus change-data-capture events (row changes that leak the internal schema and couple consumers to tables); and events versus commands — a message with one intended recipient that asks for something to be done is a command, and publishing it as an "event" hides a dependency rather than removing it.

**5.** Incrementally, by strangling one process. First, observe: deploy the process monitor and envelope so the current flow is measurable; this alone resolves "where is it stuck". Second, pick one process with real pain — here the order flow with the cancel requirement — and write down its intended definition from the monitor's data. Third, introduce the orchestrator in shadow: it consumes the same events and tracks state without acting, and its view is compared with reality. Fourth, hand over responsibilities one at a time: deadlines and the cancel window first (new behaviour, so nothing to migrate), then individual steps, each switched by a flag from "service reacts to upstream event" to "service acts on the orchestrator's command", with idempotent participants so a brief overlap is harmless. Events continue to be published throughout, so reaction-style subscribers are untouched. Fifth, remove the old subscriptions for migrated steps. Each stage is independently valuable and reversible; nine teams change one at a time on their own schedules instead of together.

### What a weak answer misses

- A criterion for which interactions to orchestrate (ordering, deadline, compensation, accountable owner) rather than "orchestration is better".
- That the missing artefact is process state: without it there are no timeouts, and stalls are silent.
- Loop prevention by emitting only on state change, backed by causation IDs, hop counters and catalogue cycle checks.
- Commands disguised as events, and CDC events leaking internal schemas.
- A migration path — monitor, shadow, step-by-step handover — instead of a rewrite.

Related: D30 (compensation failures), D27 (outbox), D31 (idempotent consumers), C36 (ordering), C37 (schema ownership), C40 (replay), N12 (logic accumulating in a central component), N29 (unknown outcome after timeout), `System-design-prep/Interviews/04-solution-order-orchestration-saga.md` (orchestrated saga with a deadline sweeper).

---

## C40 — Replaying six months of events without re-sending six months of emails

### The 60-second answer

Two separate design gaps. First, the topic is being treated as the history, and it only holds seven days: history needs a durable home — an archive in object storage written continuously by a sink connector, or tiered storage with long retention — and if neither exists today, the last six months of *events* are gone and the analytics consumer must be backfilled from the system of record instead. Second, replay was done by pushing old events back through the path live consumers listen on, and a consumer with external side effects did what it always does. Replay must be a different path: a dedicated replay topic per request (readable only by the requester), or a dedicated consumer group reading retained data at its own pace. Replayed records are marked with headers and keep their original event IDs and timestamps. Consumers are classified: state builders may replay and must be idempotent and version-aware; side-effecting consumers (email, payments, webhooks) never have access to replay topics, deduplicate on event ID with a horizon at least as long as any possible replay, and refuse to act on stale events. Then rehearse it, so replay is routine rather than an incident.

### Mechanism from first principles

**Retention is deletion.** A Kafka topic with `retention.ms` of seven days deletes whole log segments once their newest record is older than that. Consumer offsets do not keep data alive. A consumer group created today with `auto.offset.reset=earliest` starts at the oldest *remaining* record — about seven days back. There is nothing to replay beyond that unless a copy was made.

**Sizing the history** (illustrative assumptions: 5 million order events a day, 1 KB each):

- Six months ≈ 180 days × 5 million = 900 million events, about 900 GB uncompressed.
- In Kafka on broker disks with replication factor 3: 2.7 TB of block storage, plus longer recovery and rebalancing times for every broker.
- In object storage: 900 GB, a few tens of dollars a month at typical prices, less when compressed columnar.
- Replay time at 50,000 events per second: 900,000,000 / 50,000 = 18,000 s = 5 hours. At 5,000 per second (a sink doing single-row writes) it is 50 hours — so the consumer's write path, not the source, sets the schedule.

**Why last year's replay sent 400,000 emails.**

```
What was done:                                    What should exist:

archive/old offsets --> republish --> [orders]    [orders] (live) ---> notifications (side effects)
                                        |    \                   \---> order-view, search (state)
                                        v     v                   \--> archive sink --> object storage
                              notifications  order-view                                      |
                              (sends email   (wanted the                                     v
                               per event)     replay)        replay job --> [orders.replay.analytics.2026-11]
                                                                                   |  ACL: analytics only
                                                                                   v
                                                                              analytics consumer
```

A consumer cannot tell a republished event from a new one unless something tells it. The notification service's contract is "on `OrderShipped`, send an email"; it honoured it 400,000 times. Its duplicate protection, if any, was probably a deduplication table with a short time-to-live — sized for broker redelivery (minutes), not for a replay of events months old. Idempotency on event ID only works if the memory of processed IDs is at least as long as the replay horizon.

**Offsets are per group.** Each consumer group has its own committed offsets, so one group rereading a topic does not change what any other group sees. That makes "new group from the earliest offset" a safe replay mechanism for data still retained. It still shares broker resources: reading cold segments pulls old data through the page cache and competes for disk and network with live traffic.

### Diagnosis

1. **What history exists?**

```bash
kafka-configs --bootstrap-server $BS --entity-type topics --entity-name orders --describe   # retention.ms=604800000
kafka-get-offsets --bootstrap-server $BS --topic orders --time -2      # earliest offset per partition
kafka-get-offsets --bootstrap-server $BS --topic orders --time -1      # latest
```

Then: is there an archive (a sink connector and a bucket), CDC history, or an outbox table that is not purged? If none, the source for the backfill is the orders database itself, and what can be produced is current state plus whatever history tables exist — not the original events. Say so plainly rather than promise a replay.

2. **Who would be hit by a replay?** List consumer groups on the topic and classify each:

```bash
kafka-consumer-groups --bootstrap-server $BS --describe --all-groups | awk '$2=="orders"{print $1}' | sort -u
```

| Group | Effect | Replay-safe? |
|---|---|---|
| `order-view`, `search-indexer`, `analytics` | Builds its own state | Yes, if idempotent and version-aware (C36) |
| `notifications`, `payment-capture`, `partner-webhooks` | Acts on the outside world | No — must never see replays |

3. **Post-mortem of the 400,000 emails.** Confirm the mechanism: were events republished into the live topic, or was the notification group's offset reset? Check the notification service's dedupe store and its retention, and whether events carried a stable event ID at all.

4. **Capacity for the replay.** Measure the new consumer's sustained ingest rate on a one-day sample; check broker disk read throughput and network headroom at peak; decide a byte-rate quota from that.

### Fix

**1. A durable archive, continuously written.** Kafka Connect S3 sink, partitioned by event time, keeping keys and headers so a replay can reproduce records faithfully (connector property names below are from the Confluent S3 sink connector — verify against the version you run):

```properties
name=orders-archive
connector.class=io.confluent.connect.s3.S3SinkConnector
topics=orders
s3.bucket.name=corp-event-archive
s3.region=eu-west-1
storage.class=io.confluent.connect.s3.storage.S3Storage
format.class=io.confluent.connect.s3.format.avro.AvroFormat
partitioner.class=io.confluent.connect.storage.partitioner.TimeBasedPartitioner
path.format='dt'=YYYY-MM-dd/'hour'=HH
partition.duration.ms=3600000
timestamp.extractor=Record
locale=en-US
timezone=UTC
flush.size=50000
rotate.interval.ms=600000
store.kafka.keys=true
store.kafka.headers=true
```

Bucket versioning and a lifecycle policy (move to infrequent-access after 30 days, expire at the retention the business and privacy rules require). Alert on connector lag: an archive that silently stopped is the same failure as no archive.

**2. Replay into a dedicated topic.** A replay job reads the archive for the requested range and produces to `orders.replay.<requester>.<yyyy-mm>`, same key, original timestamp, with marker headers:

```java
ProducerRecord<String, byte[]> out = new ProducerRecord<>(
        replayTopic, null, original.timestamp(), original.key(), original.value());   // keep event time and key
original.headers().forEach(h -> out.headers().add(h));                                // event-id, traceparent, schema id
out.headers().add("x-replay", "true".getBytes(UTF_8));
out.headers().add("x-replay-id", replayId.getBytes(UTF_8));                           // one id per replay run
producer.send(out);
```

Access is by authorisation, not convention:

```bash
kafka-acls --bootstrap-server $BS --add --allow-principal User:analytics \
  --operation Read --topic orders.replay.analytics. --resource-pattern-type prefixed
kafka-acls --bootstrap-server $BS --add --allow-principal User:analytics \
  --operation Read --group analytics- --resource-pattern-type prefixed
# The notifications principal has no ACL on orders.replay.* and therefore cannot subscribe.
```

The analytics consumer reads the replay topic to its end, then switches to the live topic from a recorded offset or timestamp, relying on idempotent, version-checked apply to absorb the overlap.

**3. Replay of retained data with a dedicated group** (when the range is within retention):

```bash
# The group must have no active members.
kafka-consumer-groups --bootstrap-server $BS --group analytics-backfill --topic orders \
  --reset-offsets --to-datetime 2026-11-24T00:00:00.000 --dry-run
kafka-consumer-groups --bootstrap-server $BS --group analytics-backfill --topic orders \
  --reset-offsets --to-datetime 2026-11-24T00:00:00.000 --execute

# Protect live traffic: cap the replay client's fetch rate (bytes/second per broker).
kafka-configs --bootstrap-server $BS --alter --add-config 'consumer_byte_rate=20971520' \
  --entity-type clients --entity-name analytics-backfill
```

**4. Guards in side-effecting consumers** — defence in depth for the day someone bypasses the process:

```java
public void on(ConsumerRecord<String, OrderShipped> rec) {
    if (rec.headers().lastHeader("x-replay") != null) { metrics.count("replay_skipped"); return; }
    Duration age = Duration.between(rec.value().occurredAt(), clock.instant());
    if (age.compareTo(MAX_NOTIFY_AGE) > 0) { metrics.count("stale_skipped"); return; }   // e.g. 24 h
    if (!sentLog.claim(eventId(rec))) return;       // INSERT ... ON CONFLICT DO NOTHING; kept for years, not days
    mailer.sendShipped(rec.value());
}
```

**5. Make it routine.** A documented, self-service replay request (who, range, target topic, expected rate), a runbook, and a scheduled rehearsal: every quarter, rebuild one read model in staging from the archive and verify it equals production's.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Object-storage archive + replay topic | Cheap, unlimited history; isolation by ACL; open formats for analytics too | A connector and a replay job to operate; replay is a step, not instant | Default for long history |
| Tiered storage with long retention | Replay with ordinary consumers and offsets; no separate tooling | Not for compacted topics; cold reads are slower and still load brokers; feature maturity varies by platform | Clusters and platforms that support it well |
| Long retention on broker disks | Simplest | Expensive; large brokers recover and rebalance slowly | Small topics |
| New consumer group on the live topic | No copy needed; other groups unaffected | Only within retention; shares broker I/O with live traffic | Recent history, modest volume |
| Resetting an existing group's offsets | Reuses the consumer as is | Reprocesses for that group's side effects; live processing pauses behind the backlog | Pure state builders only |
| Backfill from the system of record | Works when no event history exists | Current state, not events; a separate code path | The scenario's first six months |
| Compacted snapshot topic | New consumers bootstrap current state quickly | No history; needs full-state events per key | State distribution, reference data |

### How the fix itself can fail

- **Archive gaps.** The connector was down for two days three months ago and nobody noticed. Guardrail: alert on connector lag and on missing hourly partitions; periodically reconcile counts per hour between topic and archive.
- **Schema drift over six months.** The replaying consumer must read every schema version in the range. Guardrail: transitive compatibility (C37), store the schema ID with each archived record, test replay of the oldest partition.
- **Ordering in the replay topic.** The archive's files must be replayed in per-partition offset order with the original key, and the replay topic's partition count affects key placement. Guardrail: replay partition by partition; consumers apply by version, not arrival (C36).
- **Seam between replay and live.** Events are missed or doubled at the hand-over. Guardrail: overlap the ranges deliberately and rely on idempotent, version-checked apply.
- **Replay as a load incident.** An unthrottled replay evicts the page cache and slows live consumers, or overwhelms the target database. Guardrail: quotas, off-peak scheduling, sink-side rate limits.
- **The header is stripped.** An intermediate service re-publishes without copying headers, and the replay marker is lost. Guardrail: the staleness check on `occurredAt`, and ACLs so side-effecting consumers cannot reach replay topics at all.
- **Personal data.** A six-month archive falls under erasure obligations (C38). Guardrail: lifecycle rules, per-subject encryption or an erasure process that covers the archive.

### Follow-ups

**1.** Somewhere built for it. The usual answer is object storage: a sink connector (Kafka Connect S3 sink, Kinesis Data Firehose, EventBridge archives) writes every event continuously, partitioned by time, in a format that both a replay job and analytical engines can read, with keys, headers, offsets and schema IDs preserved. Storage is cheap and durable, lifecycle rules control cost and retention, and the archive doubles as the data-lake feed. The alternative on newer Kafka is tiered storage, where the broker itself moves older segments to object storage and serves them through the normal consumer protocol, so long retention stops costing broker disk. Where neither exists, history is whatever the system of record kept — the database, its audit tables, an unpurged outbox, CDC logs — and you backfill state from that. The principle: decide for each topic whether it is a transport (short retention, archive elsewhere) or a log of record (long retention by design), and write the decision down with the topic's definition.

**2.** By metadata that the replay path sets and the live path never does. Headers: a replay flag, a replay run ID (to correlate, and to let a consumer discard a specific run), and optionally the requester. The event's identity is preserved — the same event ID and the original occurrence time in the payload, with the record timestamp set to the original time rather than the time of republishing — so idempotency and time-based logic still work. Separately from headers, the channel itself is a signal: events on `orders.replay.*` are replays by definition, which is more robust than a header that an intermediate hop could drop. Consumers should also be able to recognise staleness without any marker, by comparing occurrence time to now. Managed buses do this too: EventBridge marks replayed events with a replay-name field. What consumers do with the distinction differs by type: state builders process replays exactly as live events, relying on idempotency and versions; side-effecting ones ignore them.

**3.** Any consumer whose effect leaves the system and cannot be absorbed by idempotent state: sending email, SMS and push notifications; charging, refunding or paying out; calling partner webhooks; creating shipments or tickets in external systems; and anything that feeds those. Enforcement is layered, strongest first. Authorisation: replay topics are readable only by the requesting principal, so a notification service cannot subscribe even by mistake; replays are never published to live topics, and that rule is enforced by restricting who may produce to live topics (only the owning service). Process: replays go through a request that names the target consumer. Consumer design: side effects are idempotent on event ID with a record kept at least as long as the maximum replay horizon — a seven-day dedupe cache does nothing against a six-month replay — and guarded by a maximum event age, since nobody wants a "your order has shipped" email for an event from April. Structure: separate the state-building part of such a service from the side-effecting part, so the former can be rebuilt by replay while the latter cannot be triggered.

**4.** Isolate by channel and by resources. By channel: a dedicated replay topic, or a dedicated consumer group — each group has its own offsets, so one group's rewind is invisible to others; never reset the offsets of a group that live processing depends on unless stopping it is intended, and never republish into the live topic. By resources: throttle the replay with client quotas so it cannot monopolise broker network and disk; prefer reading from follower replicas where the cluster supports rack-aware fetching; schedule large replays off-peak; and consider replaying from the archive rather than from brokers at all, which takes the read load off the cluster entirely. Protect downstream too: the replaying consumer's database and any service it calls will see many times the normal rate, so use bulk writes and rate limits, and run it as a separate deployment so it does not starve the live instance of threads and connections. Watch live consumer lag and end-to-end latency during the replay, with a defined abort condition.

**5.** Log compaction changes retention from "by time" to "by key": the cleaner keeps at least the latest record for every key and removes older ones; a record with a null value (a tombstone) deletes the key, and is itself removed after a retention interval. A compacted topic is therefore a durable, replayable table of current state. It is the right source for bootstrapping a new consumer's state quickly — read to the end and you have the latest version of every order — provided events carry full state per key. It is not history: intermediate events are gone, so analytics over six months of changes cannot use it. Tiered storage (KIP-405; declared production-ready in Apache Kafka 3.9 — check your distribution or managed service) keeps recent segments on broker disks and moves older ones to object storage, transparently to consumers. That makes months of retention affordable and lets a new group replay with ordinary tooling. Limits to know: it does not apply to compacted topics, reads of remote segments are slower, and the brokers still serve the traffic. A sound combination: tiered or archived event topics for history, plus compacted snapshot topics for fast bootstrap.

### What a weak answer misses

- If nothing archived the events, six months of history does not exist in the broker; the honest answer is a backfill from the system of record plus an archive from now on.
- Enforcement by ACL and separate topics, not by asking consumers to check a flag.
- Idempotency horizon: a short-lived dedupe store does not protect against a long replay; add a staleness guard.
- Replay load on brokers and sinks; quotas and off-peak scheduling.
- Schema compatibility across the whole replay range, and rehearsing replays.

Related: C02 (redrive requires idempotent consumers), C05 (which transports can replay), C06 (retention set from recovery time), C36 (version-checked apply), C37 (transitive compatibility), C38 (rebuilding projections, erasure), D27 (outbox), D31 (duplicate side effects), D32 (exactly-once limits), N38 (draining a large backlog).
